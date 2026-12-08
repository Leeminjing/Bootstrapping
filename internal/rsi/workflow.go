package rsi

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"bootstrapping/internal/evaluation"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const (
	workflowName     = "bootstrapping.optimization"
	activityPrepare  = "rsi.prepare"
	activityBuild    = "rsi.build"
	activitySubmit   = "rsi.submit"
	activityCompare  = "rsi.compare"
	activityCancel   = "rsi.cancel"
	cancellationType = "rsi_cancelled"
)

type workflowInput struct {
	Key          runKey
	BuildSeconds int64
	Phase        string
}

func (s *Service) RegisterWorker(w worker.Worker) {
	w.RegisterWorkflowWithOptions(optimizationWorkflow, workflow.RegisterOptions{Name: workflowName})
	w.RegisterActivityWithOptions(s.GenerateChangeProposals, activity.RegisterOptions{Name: activityPrepare})
	w.RegisterActivityWithOptions(s.buildNext, activity.RegisterOptions{Name: activityBuild})
	w.RegisterActivityWithOptions(s.submitEvaluations, activity.RegisterOptions{Name: activitySubmit})
	w.RegisterActivityWithOptions(s.compare, activity.RegisterOptions{Name: activityCompare})
	w.RegisterActivityWithOptions(s.finishCancellation, activity.RegisterOptions{Name: activityCancel})
}

func optimizationWorkflow(ctx workflow.Context, in workflowInput) (runErr error) {
	normal := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{MaximumInterval: 30 * time.Second},
	})
	defer func() {
		if !isWorkflowCancellation(runErr) && !isWorkflowCancellation(ctx.Err()) {
			return
		}
		detached, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		detached = workflow.WithActivityOptions(detached, workflow.ActivityOptions{
			StartToCloseTimeout: 2 * time.Minute,
			RetryPolicy:         &temporal.RetryPolicy{MaximumInterval: 30 * time.Second},
		})
		runErr = workflow.ExecuteActivity(detached, activityCancel, in.Key).Get(detached, nil)
	}()
	if in.Phase != "compare" {
		if err := workflow.ExecuteActivity(normal, activityPrepare, in.Key).Get(normal, nil); err != nil {
			return err
		}
		build := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: time.Duration(in.BuildSeconds)*time.Second + 2*time.Minute,
			HeartbeatTimeout:    20 * time.Second,
			RetryPolicy:         &temporal.RetryPolicy{MaximumInterval: 30 * time.Second},
		})
		for batch := 0; ; batch++ {
			if batch == 32 {
				return workflow.NewContinueAsNewError(ctx, optimizationWorkflow, in)
			}
			var didBuild bool
			if err := workflow.ExecuteActivity(build, activityBuild, in.Key).Get(build, &didBuild); err != nil {
				return err
			}
			if !didBuild {
				break
			}
		}
		if err := workflow.ExecuteActivity(normal, activitySubmit, in.Key).Get(normal, nil); err != nil {
			return err
		}
	}
	for poll := 0; poll < 120; poll++ {
		var finished bool
		if err := workflow.ExecuteActivity(normal, activityCompare, in.Key).Get(normal, &finished); err != nil {
			return err
		}
		if finished {
			return nil
		}
		if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
			return err
		}
	}
	in.Phase = "compare"
	return workflow.NewContinueAsNewError(ctx, optimizationWorkflow, in)
}

func isWorkflowCancellation(err error) bool {
	var app *temporal.ApplicationError
	return temporal.IsCanceledError(err) || errors.As(err, &app) && app.Type() == cancellationType
}

func workflowError(err error) error {
	if errors.Is(err, errCancelled) {
		return temporal.NewNonRetryableApplicationError("optimization was cancelled", cancellationType, err)
	}
	return err
}

func (s *Service) buildNext(ctx context.Context, key runKey) (bool, error) {
	run, err := s.run(ctx, key)
	if err != nil {
		return false, err
	}
	if run.State != "building" {
		return false, nil
	}
	proposals, err := loadProposals(ctx, s.db, key)
	if err != nil {
		return false, err
	}
	for _, proposal := range proposals {
		if terminalProposal(proposal.State) {
			if err := s.releaseSession(ctx, key.Project, proposal.SessionID); err != nil {
				return false, err
			}
			continue
		}
		heartbeatCtx, stop := context.WithCancel(ctx)
		defer stop()
		go heartbeat(heartbeatCtx, proposal.ID)
		return true, workflowError(s.BuildProposal(ctx, key, proposal))
	}
	return false, nil
}

func heartbeat(ctx context.Context, detail string) {
	activity.RecordHeartbeat(ctx, detail)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			activity.RecordHeartbeat(ctx, detail)
		}
	}
}

func (s *Service) submitEvaluations(ctx context.Context, key runKey) error {
	candidates, err := s.FreezeCandidates(ctx, key)
	if err != nil || len(candidates) == 0 {
		return workflowError(err)
	}
	record, err := s.run(ctx, key)
	if err != nil {
		return err
	}
	if err := s.ResolveBaseline(ctx, key, record); err != nil {
		return workflowError(err)
	}
	return workflowError(s.EvaluateCandidates(ctx, key, record, candidates))
}

func (s *Service) compare(ctx context.Context, key runKey) (bool, error) {
	done, err := s.compareAndCommit(ctx, key)
	return done, workflowError(err)
}

func (s *Service) Dispatch(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := s.dispatchPending(ctx); err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "optimization workflow dispatch requires retry", "error", err)
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	return ctx.Err()
}

func (s *Service) dispatchPending(ctx context.Context) error {
	type pending struct {
		Key          runKey
		State        string
		BuildSeconds int64
	}
	list := []pending{}
	rows, err := s.db.Query(ctx, `SELECT project_id,run_id,state,(request->'budget'->>'build_seconds')::bigint
		FROM rsi_runs WHERE (NOT workflow_started AND state IN ('building','evaluating')) OR state='cancelling'
		ORDER BY updated_at,run_id LIMIT 100`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var item pending
		if err := rows.Scan(&item.Key.Project, &item.Key.ID, &item.State, &item.BuildSeconds); err != nil {
			return err
		}
		list = append(list, item)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	var allErr error
	for _, item := range list {
		if item.State == "cancelling" {
			// Reconcile directly even when Temporal never accepted the workflow.
			allErr = errors.Join(allErr, s.dispatchCancellation(ctx, item.Key))
			continue
		}
		call, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err := s.temporal.ExecuteWorkflow(call, client.StartWorkflowOptions{
			ID: item.Key.ID, TaskQueue: s.queue,
			WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		}, workflowName, workflowInput{Key: item.Key, BuildSeconds: item.BuildSeconds})
		cancel()
		if err == nil {
			_, err = s.db.Exec(ctx, "UPDATE rsi_runs SET workflow_started=true WHERE project_id=$1 AND run_id=$2", item.Key.Project, item.Key.ID)
		}
		allErr = errors.Join(allErr, err)
	}
	return allErr
}

func (s *Service) dispatchCancellation(ctx context.Context, key runKey) error {
	call, cancel := context.WithTimeout(ctx, 10*time.Second)
	err := s.temporal.CancelWorkflow(call, key.ID, "")
	cancel()
	var missing *serviceerror.NotFound
	if err != nil && !errors.As(err, &missing) {
		slog.WarnContext(ctx, "optimization workflow cancellation will be retried", "run", key.ID, "error", err)
	}
	cleanup, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	cleanupErr := s.finishCancellation(cleanup, key)
	if errors.Is(cleanupErr, errCancellationPending) {
		return nil
	}
	return cleanupErr
}

var errCancellationPending = errors.New("owned experiments are settling cancellation")

func (s *Service) finishCancellation(ctx context.Context, key runKey) error {
	run, err := s.cancelBuilds(ctx, key)
	if err != nil || run.State != "cancelling" {
		return err
	}
	evidence, pending, err := s.cancelExperiments(ctx, key)
	if err != nil {
		return err
	}
	if pending {
		return errCancellationPending
	}
	_, err = s.CommitVersionDecision(ctx, key.Project, run.AgentID, decisionInput{
		RunID: &key.ID, Expected: run.ReferenceVersionID, Action: "cancel", Reason: "optimization was cancelled",
		RequestKey: "optimization:" + key.ID, Request: selection{Reason: "optimization was cancelled"}, ExperimentIDs: evidence,
	})
	return err
}

func (s *Service) cancelBuilds(ctx context.Context, key runKey) (runRecord, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return runRecord{}, err
	}
	defer tx.Rollback(context.Background())
	run, err := runForUpdate(ctx, tx, key)
	if err != nil || run.State != "cancelling" {
		return run, err
	}
	if _, err := tx.Exec(ctx, `UPDATE rsi_proposals SET state='cancelled',error='optimization was cancelled'
		WHERE project_id=$1 AND run_id=$2 AND state IN ('queued','building')`, key.Project, key.ID); err != nil {
		return run, err
	}
	if _, err := tx.Exec(ctx, `UPDATE rsi_sessions s SET state='cancelled'
		FROM rsi_proposals p WHERE p.project_id=$1 AND p.run_id=$2 AND s.project_id=p.project_id
		AND s.session_id=p.session_id AND s.state='running'`, key.Project, key.ID); err != nil {
		return run, err
	}
	if _, err := tx.Exec(ctx, `UPDATE rsi_cells c SET state='interrupted',error='optimization was cancelled'
		FROM rsi_proposals p WHERE p.project_id=$1 AND p.run_id=$2 AND c.project_id=p.project_id
		AND c.session_id=p.session_id AND c.state='running'`, key.Project, key.ID); err != nil {
		return run, err
	}
	proposals, err := loadProposals(ctx, tx, key)
	if err != nil {
		return run, err
	}
	if err := tx.Commit(ctx); err != nil {
		return run, err
	}
	for _, p := range proposals {
		if err := s.releaseSession(ctx, key.Project, p.SessionID); err != nil {
			return run, err
		}
	}
	return run, nil
}

func (s *Service) cancelExperiments(ctx context.Context, key runKey) ([]string, bool, error) {
	links, err := loadExperiments(ctx, s.db, key)
	if err != nil {
		return nil, false, err
	}
	evidence := []string{}
	pending := false
	for _, link := range links {
		if link.ID == nil {
			continue
		}
		id := *link.ID
		if _, err := s.eval.GetArchivedResult(ctx, key.Project, id); err == nil {
			evidence = append(evidence, id)
			continue
		} else if !errors.Is(err, evaluation.ErrPending) {
			return nil, false, err
		}
		if !link.CreatedByRun {
			continue
		}
		var shared bool
		if err := s.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM rsi_experiments
			WHERE project_id=$1 AND experiment_id=$2 AND run_id<>$3)`, key.Project, id, key.ID).Scan(&shared); err != nil {
			return nil, false, err
		}
		if shared {
			continue
		}
		if err := s.eval.CancelJob(ctx, key.Project, id); err != nil {
			return nil, false, err
		}
		pending = true
	}
	return evidence, pending, nil
}
