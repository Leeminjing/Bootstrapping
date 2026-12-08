package evaluation

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const (
	jobWorkflowName = "touchstone.run-job"
	beginJobName    = "touchstone.begin-job"
	queueWindowName = "touchstone.queue-trials"
	runTrialName    = "touchstone.run-trial"
	settleJobName   = "touchstone.settle-job"

	windowCapacity = 128
	historySamples = 256
)

func (s *Service) RegisterWorker(w interface {
	worker.ActivityRegistry
	worker.WorkflowRegistry
}) {
	w.RegisterWorkflowWithOptions(RunJob, workflow.RegisterOptions{Name: jobWorkflowName})
	w.RegisterActivityWithOptions(s.beginJob, activity.RegisterOptions{Name: beginJobName})
	w.RegisterActivityWithOptions(s.queueWindow, activity.RegisterOptions{Name: queueWindowName})
	w.RegisterActivityWithOptions(s.runTrial, activity.RegisterOptions{Name: runTrialName})
	w.RegisterActivityWithOptions(s.settleJob, activity.RegisterOptions{Name: settleJobName})
}

func RunJob(ctx workflow.Context, ref jobRef, cursor int64) (err error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 5 * time.Minute, WaitForCancellation: true})
	waitCtx, releaseWait := workflow.NewDisconnectedContext(ctx)
	defer releaseWait()
	defer func() {
		if ctx.Err() != nil {
			err = workflow.ExecuteActivity(waitCtx, settleJobName, ref, true).Get(waitCtx, nil)
		}
	}()
	var size jobSize
	if err := workflow.ExecuteActivity(ctx, beginJobName, ref).Get(waitCtx, &size); err != nil {
		return err
	}
	if size.Cancel {
		return workflow.ExecuteActivity(waitCtx, settleJobName, ref, true).Get(waitCtx, nil)
	}
	if cursor < size.Total {
		segmentEnd := cursor + min(int64(historySamples), size.Total-cursor)
		capacity := min(size.Concurrency, windowCapacity)
		trialCtx, stopTrials := workflow.WithCancel(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: size.Timeout + 4*time.Minute, HeartbeatTimeout: 15 * time.Second, WaitForCancellation: true,
		}))
		defer stopTrials()
		results := workflow.NewBufferedChannel(waitCtx, capacity)
		inFlight := 0
		cancelled := false
		for cursor < segmentEnd || inFlight > 0 {
			room := min(int64(capacity-inFlight), segmentEnd-cursor)
			if room > 0 && err == nil && !cancelled && ctx.Err() == nil {
				var queued taskWindow
				err = workflow.ExecuteActivity(ctx, queueWindowName, ref, cursor, int(room)).Get(waitCtx, &queued)
				if err != nil || queued.Cancel {
					cancelled = queued.Cancel
					stopTrials()
				} else {
					cursor += int64(len(queued.Trials))
					inFlight += len(queued.Trials)
					for _, ref := range queued.Trials {
						trial := ref
						workflow.Go(trialCtx, func(slotCtx workflow.Context) {
							results.Send(waitCtx, sampleSlotResult{Err: runSampleSlot(slotCtx, trial)})
						})
					}
				}
			}
			if inFlight == 0 {
				break
			}
			var result sampleSlotResult
			results.Receive(waitCtx, &result)
			inFlight--
			if result.Err != nil && err == nil {
				err = result.Err
				stopTrials()
			}
		}
		if cancelled && ctx.Err() == nil {
			return workflow.ExecuteActivity(waitCtx, settleJobName, ref, true).Get(waitCtx, nil)
		}
		if err != nil || ctx.Err() != nil {
			return err
		}
	}
	if cursor < size.Total {
		return workflow.NewContinueAsNewError(ctx, jobWorkflowName, ref, cursor)
	}
	return workflow.ExecuteActivity(ctx, settleJobName, ref, false).Get(waitCtx, nil)
}

func runSampleSlot(ctx workflow.Context, trial trialRef) error {
	waitCtx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	for ctx.Err() == nil {
		var outcome trialOutcome
		if err := workflow.ExecuteActivity(ctx, runTrialName, trial).Get(waitCtx, &outcome); err != nil {
			return err
		}
		if outcome.Next == nil {
			return nil
		}
		trial = *outcome.Next
	}
	return ctx.Err()
}

type dispatchEntry struct {
	jobRef
	WorkflowStarted  bool
	CancelRequested  bool
	CancelDispatched bool
}

type sampleSlotResult struct {
	Err error
}

func (s *Service) Dispatch(ctx context.Context, temporalClient client.Client, queue string) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if err := s.dispatchJobs(ctx, temporalClient, queue); err != nil && ctx.Err() == nil {
			slog.Warn("dispatch Touchstone jobs", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *Service) dispatchJobs(ctx context.Context, temporalClient client.Client, queue string) error {
	rows, err := s.db.Query(ctx, `SELECT project_id,experiment_id,id,workflow_started,cancel_requested,cancel_dispatched
		FROM evaluation_jobs WHERE NOT workflow_started OR (cancel_requested AND NOT cancel_dispatched) ORDER BY id LIMIT 128`)
	if err != nil {
		return err
	}
	entries, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (dispatchEntry, error) {
		var entry dispatchEntry
		err := row.Scan(&entry.ProjectID, &entry.ExperimentID, &entry.JobID, &entry.WorkflowStarted, &entry.CancelRequested, &entry.CancelDispatched)
		return entry, err
	})
	if err != nil {
		return err
	}
	var result error
	for _, entry := range entries {
		deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
		result = errors.Join(result, s.dispatchJob(deadline, temporalClient, queue, entry))
		cancel()
	}
	return result
}

func (s *Service) dispatchJob(ctx context.Context, temporalClient client.Client, queue string, entry dispatchEntry) error {
	if !entry.WorkflowStarted {
		_, err := temporalClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: entry.JobID, TaskQueue: queue, WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
			RetryPolicy: &temporal.RetryPolicy{MaximumInterval: time.Minute},
		}, jobWorkflowName, entry.jobRef, int64(0))
		if err != nil {
			return err
		}
		if _, err := s.db.Exec(ctx, `UPDATE evaluation_jobs SET workflow_started=true WHERE id=$1`, entry.JobID); err != nil {
			return err
		}
	}
	if entry.CancelRequested && !entry.CancelDispatched {
		if err := temporalClient.CancelWorkflow(ctx, entry.JobID, ""); err != nil {
			var missing *serviceerror.NotFound
			if !errors.As(err, &missing) {
				return err
			}
		}
		if _, err := s.db.Exec(ctx, `UPDATE evaluation_jobs SET cancel_dispatched=true WHERE id=$1`, entry.JobID); err != nil {
			return err
		}
	}
	return nil
}
