package evaluation

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"bootstrapping/internal/catalog"
	"bootstrapping/internal/evidence"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/activity"
)

type jobRef struct {
	ProjectID    string
	ExperimentID string
	JobID        string
}

type jobSize struct {
	Total       int64
	Concurrency int
	Timeout     time.Duration
	Cancel      bool
}

type trialRef struct {
	jobRef
	ID      string
	ItemID  string
	Sample  int
	Attempt int
	RetryOf string
}

type trialOutcome struct {
	Next *trialRef
}

type executionLease struct {
	Plan          FrozenPlan
	Agent         catalog.AgentExecution
	Item          FrozenItem
	TraceID       string
	Generation    int64
	StartedAt     time.Time
	SkipExecution bool
	Cancel        bool
}

func makeTrial(ref jobRef, item string, sample, attempt int, previous string) trialRef {
	id, _ := digest([]any{ref.JobID, item, sample, attempt})
	return trialRef{jobRef: ref, ID: "trial_" + id[:32], ItemID: item, Sample: sample, Attempt: attempt, RetryOf: previous}
}

func (s *Service) beginJob(ctx context.Context, ref jobRef) (jobSize, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return jobSize{}, err
	}
	defer tx.Rollback(ctx)
	var plan FrozenPlan
	var cancel bool
	var state string
	err = tx.QueryRow(ctx, `SELECT e.plan,j.state,j.cancel_requested FROM evaluation_jobs j JOIN evaluation_experiments e ON e.id=j.experiment_id
		WHERE j.project_id=$1 AND j.id=$2 AND e.id=$3 FOR UPDATE OF j`, ref.ProjectID, ref.JobID, ref.ExperimentID).Scan(&plan, &state, &cancel)
	if err != nil {
		return jobSize{}, err
	}
	if state == "ended" || state == "cancelled" {
		return jobSize{Cancel: state == "cancelled"}, nil
	}
	if !cancel && state == "queued" {
		_, err = tx.Exec(ctx, `UPDATE evaluation_jobs SET state='running' WHERE id=$1`, ref.JobID)
		if err != nil {
			return jobSize{}, err
		}
		_, err = tx.Exec(ctx, `UPDATE evaluation_experiments SET state='running',revision=revision+1,updated_at=clock_timestamp() WHERE id=$1`, ref.ExperimentID)
		if err != nil {
			return jobSize{}, err
		}
	}
	return jobSize{Total: int64(len(plan.Items)) * int64(plan.Samples), Concurrency: plan.Concurrency,
		Timeout: time.Duration(plan.TimeoutSeconds) * time.Second, Cancel: cancel}, tx.Commit(ctx)
}

type taskWindow struct {
	Trials []trialRef
	Cancel bool
}

func (s *Service) queueWindow(ctx context.Context, ref jobRef, offset int64, count int) (taskWindow, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return taskWindow{}, err
	}
	defer tx.Rollback(ctx)
	var plan FrozenPlan
	var cancel bool
	err = tx.QueryRow(ctx, `SELECT e.plan,j.cancel_requested FROM evaluation_jobs j JOIN evaluation_experiments e ON e.id=j.experiment_id
		WHERE j.id=$1 AND j.project_id=$2 AND e.id=$3 AND j.state='running' FOR UPDATE OF j`, ref.JobID, ref.ProjectID, ref.ExperimentID).Scan(&plan, &cancel)
	if err != nil {
		return taskWindow{}, err
	}
	if cancel {
		return taskWindow{Cancel: true}, nil
	}
	window := taskWindow{Trials: make([]trialRef, 0, count)}
	for itemOffset := offset; itemOffset < offset+int64(count); itemOffset++ {
		itemIndex, sample := itemOffset/int64(plan.Samples), int(itemOffset%int64(plan.Samples))
		trial := makeTrial(ref, plan.Items[itemIndex].ID, sample, 0, "")
		_, err = tx.Exec(ctx, `INSERT INTO evaluation_samples(experiment_id,item_id,sample_no,state) VALUES($1,$2,$3,'pending') ON CONFLICT DO NOTHING`,
			ref.ExperimentID, trial.ItemID, sample)
		if err != nil {
			return taskWindow{}, err
		}
		if err = insertTrial(ctx, tx, trial); err != nil {
			return taskWindow{}, err
		}
		window.Trials = append(window.Trials, trial)
	}
	return window, tx.Commit(ctx)
}

func insertTrial(ctx context.Context, tx pgx.Tx, t trialRef) error {
	_, err := tx.Exec(ctx, `INSERT INTO evaluation_trials(id,experiment_id,item_id,sample_no,attempt_no,retry_of,state)
		VALUES($1,$2,$3,$4,$5,NULLIF($6,''),'queued') ON CONFLICT(id) DO NOTHING`,
		t.ID, t.ExperimentID, t.ItemID, t.Sample, t.Attempt, t.RetryOf)
	return err
}

func (s *Service) claimTrial(ctx context.Context, ref trialRef) (executionLease, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return executionLease{}, err
	}
	defer tx.Rollback(ctx)
	var lease executionLease
	var ordinal int
	err = tx.QueryRow(ctx, `SELECT e.plan,e.agent_execution,i.trace_id,i.ordinal,j.cancel_requested
		FROM evaluation_jobs j JOIN evaluation_experiments e ON e.id=j.experiment_id
		JOIN evaluation_items i ON i.experiment_id=e.id AND i.item_id=$4
		WHERE j.id=$1 AND j.project_id=$2 AND e.id=$3 FOR UPDATE OF j`, ref.JobID, ref.ProjectID, ref.ExperimentID, ref.ItemID).
		Scan(&lease.Plan, &lease.Agent, &lease.TraceID, &ordinal, &lease.Cancel)
	if err != nil {
		return executionLease{}, err
	}
	if lease.Cancel {
		return lease, nil
	}
	lease.Item = lease.Plan.Items[ordinal]
	err = tx.QueryRow(ctx, `UPDATE evaluation_trials SET state='running',started_at=COALESCE(started_at,clock_timestamp()),generation=generation+1
		WHERE id=$1 AND state IN ('queued','running') AND NOT score_archived
		RETURNING generation,started_at`, ref.ID).Scan(&lease.Generation, &lease.StartedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		lease.SkipExecution = true
	} else if err != nil {
		return executionLease{}, err
	}
	return lease, tx.Commit(ctx)
}

func (s *Service) runTrial(ctx context.Context, ref trialRef) (trialOutcome, error) {
	heartbeatDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(3 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatDone:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				activity.RecordHeartbeat(ctx, ref.ID)
			}
		}
	}()
	defer close(heartbeatDone)
	activity.RecordHeartbeat(ctx, ref.ID)

	lease, err := s.claimTrial(ctx, ref)
	if err != nil || lease.Cancel {
		return trialOutcome{}, err
	}
	if !lease.SkipExecution {
		if err := s.executeClaimedTrial(ctx, ref, lease); err != nil {
			return trialOutcome{}, err
		}
	}
	if err := s.cleanupTrial(ctx, ref); err != nil {
		return trialOutcome{}, err
	}
	next := makeTrial(ref.jobRef, ref.ItemID, ref.Sample, ref.Attempt+1, ref.ID)
	var exists bool
	err = s.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM evaluation_trials WHERE id=$1)`, next.ID).Scan(&exists)
	if !exists || err != nil {
		return trialOutcome{}, err
	}
	return trialOutcome{Next: &next}, nil
}

func (s *Service) executeClaimedTrial(ctx context.Context, ref trialRef, lease executionLease) error {
	timeout := time.Duration(lease.Plan.TimeoutSeconds) * time.Second
	deadline := lease.StartedAt.Add(timeout)
	runCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	var result RunResult
	var err error
	if runCtx.Err() == nil {
		result, err = s.runner.ExecuteTrial(runCtx, Execution{ProjectID: ref.ProjectID, TrialID: ref.ID,
			Agent: lease.Agent, Item: lease.Item, Model: lease.Plan.Model, ModelOptions: lease.Plan.ModelOptions, Timeout: timeout, Deadline: deadline})
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		result.Failure, result.Retryable = "trial execution timed out", true
	} else if err != nil {
		return err
	}
	finished := time.Now().UTC()
	if finished.Before(lease.StartedAt) {
		finished = lease.StartedAt
	}
	draft := evidence.TrialResult{ProjectID: ref.ProjectID, ExperimentID: ref.ExperimentID, ItemID: ref.ItemID,
		TraceID: lease.TraceID, TrialID: ref.ID, RetryOf: ref.RetryOf, Status: "scored", Sample: ref.Sample,
		StartedAt: lease.StartedAt, FinishedAt: &finished, Output: result.Output, Observations: result.Observations, Artifacts: result.Artifacts}
	if result.Failure == "" {
		draft.Scores, err = verifyScores(lease.Item.Verifier, result.Scores)
		if err != nil {
			result.Failure, result.Retryable = err.Error(), true
		}
	}
	if result.Failure != "" {
		draft.Scores, draft.Status, draft.Error = nil, "failed", result.Failure
	}
	prepared, err := s.evidence.PrepareTrial(ctx, draft)
	if err != nil {
		return err
	}
	return s.commitTrial(ctx, ref, lease.Generation, prepared, result.Retryable && ref.Attempt < lease.Plan.MaxRetries)
}

func verifyScores(verifier catalog.Verifier, values map[string]float64) ([]evidence.Score, error) {
	out := make([]evidence.Score, 0, len(verifier.Metrics))
	for _, metric := range verifier.Metrics {
		value, present := values[metric.Name]
		if !present || math.IsNaN(value) || math.IsInf(value, 0) ||
			(metric.Min != nil && value < *metric.Min) || (metric.Max != nil && value > *metric.Max) {
			if metric.Required {
				return nil, fmt.Errorf("required verifier metric %q is missing or invalid", metric.Name)
			}
			continue
		}
		out = append(out, evidence.Score{Metric: metric.Name, VerifierRef: verifier.Ref, Value: value})
	}
	if len(out) == 0 {
		return nil, errors.New("verifier returned no valid scores")
	}
	return out, nil
}

func (s *Service) commitTrial(ctx context.Context, ref trialRef, generation int64, result evidence.TrialResult, retry bool) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var cancelled bool
	if err = tx.QueryRow(ctx, `SELECT cancel_requested FROM evaluation_jobs WHERE id=$1 FOR UPDATE`, ref.JobID).Scan(&cancelled); err != nil {
		return err
	}
	if cancelled {
		return nil
	}
	scored := result.Status == "scored"
	tag, err := tx.Exec(ctx, `UPDATE evaluation_trials SET score_archived=$4,
		state=CASE WHEN $4 THEN state ELSE $2 END,
		ended_at=CASE WHEN $4 THEN ended_at ELSE clock_timestamp() END
		WHERE id=$1 AND state='running' AND generation=$3 AND NOT score_archived`, ref.ID, result.Status, generation, scored)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errors.New("trial execution claim was replaced before archival")
	}
	if err := s.evidence.ArchiveTrialResult(ctx, tx, result); err != nil {
		return err
	}
	if scored {
		return tx.Commit(ctx)
	}
	if result.Status == "failed" && retry {
		if err := insertTrial(ctx, tx, makeTrial(ref.jobRef, ref.ItemID, ref.Sample, ref.Attempt+1, ref.ID)); err != nil {
			return err
		}
	} else if err := completeSample(ctx, tx, ref, "missing"); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE evaluation_experiments SET revision=revision+1,updated_at=clock_timestamp() WHERE id=$1`, ref.ExperimentID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Service) cleanupTrial(ctx context.Context, ref trialRef) error {
	var cleaned bool
	err := s.db.QueryRow(ctx, `SELECT cleaned_up FROM evaluation_trials WHERE id=$1`, ref.ID).Scan(&cleaned)
	if err != nil || cleaned {
		return err
	}
	if err = s.runner.ReleaseTrial(ctx, ref.ProjectID, ref.ID); err != nil {
		return err
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// Match the archive transaction's lock order. Release runs outside the
	// transaction, and only the first cleanup can settle the archived score.
	if _, err := tx.Exec(ctx, `SELECT id FROM evaluation_jobs WHERE id=$1 FOR UPDATE`, ref.JobID); err != nil {
		return err
	}
	var scored bool
	err = tx.QueryRow(ctx, `UPDATE evaluation_trials SET cleaned_up=true,
		state=CASE WHEN score_archived THEN 'scored' ELSE state END,
		ended_at=CASE WHEN score_archived THEN clock_timestamp() ELSE ended_at END
		WHERE id=$1 AND NOT cleaned_up RETURNING score_archived`, ref.ID).Scan(&scored)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if scored {
		if err := completeSample(ctx, tx, ref, "scored"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE evaluation_experiments SET revision=revision+1,updated_at=clock_timestamp() WHERE id=$1`, ref.ExperimentID); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func completeSample(ctx context.Context, tx pgx.Tx, ref trialRef, status string) error {
	if _, err := tx.Exec(ctx, `UPDATE evaluation_samples SET state=$4 WHERE experiment_id=$1 AND item_id=$2 AND sample_no=$3`,
		ref.ExperimentID, ref.ItemID, ref.Sample, status); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE evaluation_jobs SET completed_samples=completed_samples+1 WHERE id=$1`, ref.JobID)
	return err
}

func summarizeFailure(name, message string) string {
	// Only trust structured runtime diagnostics, capped to keep status payloads bounded.
	message = strings.TrimSpace(message)
	const limit = 2048
	runes := []rune(message)
	if len(runes) > limit {
		message = string(runes[:limit])
	}
	if message == "" {
		return name
	}
	return name + ": " + message
}
