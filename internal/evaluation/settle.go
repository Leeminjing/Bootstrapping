package evaluation

import (
	"context"
	"errors"
	"math"
	"time"

	"bootstrapping/internal/evidence"
	"github.com/jackc/pgx/v5"
)

type average struct {
	mean  float64
	count int
}

func (a *average) add(value float64) {
	a.count++
	if a.count == 1 {
		a.mean = value
		return
	}
	// Subtracting scores of opposite signs could overflow a finite float64.
	if math.Signbit(a.mean) != math.Signbit(value) {
		a.mean = a.mean*(1-1/float64(a.count)) + value/float64(a.count)
	} else {
		a.mean += (value - a.mean) / float64(a.count)
	}
}

func (a *average) value() *float64 {
	if a.count == 0 {
		return nil
	}
	value := a.mean
	return &value
}

func aggregate(plan FrozenPlan, scores map[string][]evidence.Score) ArchivedResult {
	result := ArchivedResult{
		Scores: make(map[string]MetricResult), Items: make(map[string]map[string]MetricResult, len(plan.Items)),
		ItemCoverage: make(map[string]MetricResult),
	}
	macro := make(map[string]*average)
	for _, item := range plan.Items {
		metrics := make(map[string]MetricResult)
		itemAverages := make(map[string]*average, len(item.Verifier.Metrics))
		for _, metric := range item.Verifier.Metrics {
			itemAverages[metric.Name] = &average{}
		}
		for _, score := range scores[item.ID] {
			a := itemAverages[score.Metric]
			if a != nil {
				a.add(score.Value)
			}
		}
		for metric, a := range itemAverages {
			metrics[metric] = MetricResult{Value: a.value(), Valid: a.count, Expected: plan.Samples, Missing: plan.Samples - a.count}
			sampleTotal := result.Scores[metric]
			sampleTotal.Valid += a.count
			sampleTotal.Expected += plan.Samples
			sampleTotal.Missing += plan.Samples - a.count
			result.Scores[metric] = sampleTotal
			itemTotal := result.ItemCoverage[metric]
			itemTotal.Expected++
			m := macro[metric]
			if m == nil {
				m = &average{}
				macro[metric] = m
			}
			if a.count > 0 {
				m.add(a.mean)
				itemTotal.Valid++
			} else {
				itemTotal.Missing++
			}
			result.ItemCoverage[metric] = itemTotal
		}
		result.Items[item.ID] = metrics
	}
	for metric, m := range macro {
		total := result.Scores[metric]
		total.Value = m.value()
		result.Scores[metric] = total
		itemTotal := result.ItemCoverage[metric]
		itemTotal.Value = total.Value
		result.ItemCoverage[metric] = itemTotal
	}
	return result
}

func (s *Service) settleJob(ctx context.Context, ref jobRef, forceCancel bool) error {
	if forceCancel {
		if err := s.CancelJob(ctx, ref.ProjectID, ref.ExperimentID); err != nil {
			return err
		}
	}
	var cancel bool
	if err := s.db.QueryRow(ctx, `SELECT cancel_requested FROM evaluation_jobs WHERE id=$1 AND project_id=$2 AND experiment_id=$3`,
		ref.JobID, ref.ProjectID, ref.ExperimentID).Scan(&cancel); err != nil {
		return err
	}
	if cancel {
		if err := s.cancelTrials(ctx, ref); err != nil {
			return err
		}
	}

	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var state string
	var latestCancel bool
	var completed int64
	var plan FrozenPlan
	err = tx.QueryRow(ctx, `SELECT j.state,j.cancel_requested,j.completed_samples,e.plan FROM evaluation_jobs j
		JOIN evaluation_experiments e ON e.id=j.experiment_id
		WHERE j.id=$1 AND j.project_id=$2 AND e.id=$3 FOR UPDATE OF j`, ref.JobID, ref.ProjectID, ref.ExperimentID).
		Scan(&state, &latestCancel, &completed, &plan)
	if err != nil || state == "ended" || state == "cancelled" {
		return err
	}
	if latestCancel != cancel {
		return errors.New("cancellation requested before settlement; retry settlement with cleanup")
	}
	total := int64(len(plan.Items)) * int64(plan.Samples)
	if !cancel && completed != total {
		return errors.New("all samples must be settled before job completion")
	}
	scores, err := s.scoredItems(ctx, tx, ref)
	if err != nil {
		return err
	}
	result := aggregate(plan, scores)
	result.ExperimentID, result.Cancelled = ref.ExperimentID, cancel
	projected, err := projectedItems(ctx, tx, ref.ExperimentID, result.Items)
	if err != nil {
		return err
	}
	expState, jobState := "awaiting_analysis", "ended"
	if cancel {
		expState, jobState = "cancelled", "cancelled"
		_, err = tx.Exec(ctx, `UPDATE evaluation_samples SET state='missing' WHERE experiment_id=$1 AND state='pending'`, ref.ExperimentID)
		if err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `UPDATE evaluation_jobs SET state=$2,completed_samples=$3 WHERE id=$1`, ref.JobID, jobState, total)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE evaluation_experiments SET state=$2,result=$3,revision=revision+1,updated_at=clock_timestamp() WHERE id=$1`,
		ref.ExperimentID, expState, result)
	if err != nil {
		return err
	}
	if err := s.evidence.FinalizeExperiment(ctx, tx, evidence.Projection{ProjectID: ref.ProjectID,
		ExperimentID: ref.ExperimentID, PlanDigest: plan.Fingerprint, Items: projected}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Service) cancelTrials(ctx context.Context, job jobRef) error {
	rows, err := s.db.Query(ctx, `SELECT t.id,t.item_id,t.sample_no,t.attempt_no,COALESCE(t.retry_of,''),i.trace_id,t.state,t.started_at,t.score_archived
		FROM evaluation_trials t JOIN evaluation_items i ON i.experiment_id=t.experiment_id AND i.item_id=t.item_id
		WHERE t.experiment_id=$1 AND (NOT t.cleaned_up OR t.state IN ('queued','running')) ORDER BY t.id`, job.ExperimentID)
	if err != nil {
		return err
	}
	type cancelledTrial struct {
		ref           trialRef
		trace         string
		state         string
		started       *time.Time
		scoreArchived bool
	}
	trials, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (cancelledTrial, error) {
		trial := cancelledTrial{ref: trialRef{jobRef: job}}
		err := row.Scan(&trial.ref.ID, &trial.ref.ItemID, &trial.ref.Sample, &trial.ref.Attempt, &trial.ref.RetryOf, &trial.trace, &trial.state, &trial.started, &trial.scoreArchived)
		return trial, err
	})
	if err != nil {
		return err
	}
	for _, trial := range trials {
		if err := s.cleanupTrial(ctx, trial.ref); err != nil {
			return err
		}
		if trial.scoreArchived || (trial.state != "queued" && trial.state != "running") {
			continue
		}
		record := evidence.TrialResult{ProjectID: job.ProjectID, ExperimentID: job.ExperimentID, ItemID: trial.ref.ItemID,
			TrialID: trial.ref.ID, TraceID: trial.trace, RetryOf: trial.ref.RetryOf, Sample: trial.ref.Sample,
			Status: "cancelled", Error: "job was cancelled"}
		finished := time.Now().UTC()
		if trial.started != nil {
			record.StartedAt = *trial.started
			if finished.Before(*trial.started) {
				finished = *trial.started
			}
		}
		record.FinishedAt = &finished
		prepared, err := s.evidence.PrepareTrial(ctx, record)
		if err != nil {
			return err
		}
		if err := s.recordCancelledTrial(ctx, prepared); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) recordCancelledTrial(ctx context.Context, result evidence.TrialResult) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `UPDATE evaluation_trials SET state='cancelled',generation=generation+1,ended_at=clock_timestamp()
		WHERE id=$1 AND state IN ('queued','running')`, result.TrialID)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	if err := s.evidence.ArchiveTrialResult(ctx, tx, result); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Service) scoredItems(ctx context.Context, tx pgx.Tx, ref jobRef) (map[string][]evidence.Score, error) {
	results, err := s.evidence.ReadExperimentTrialScores(ctx, tx, ref.ProjectID, ref.ExperimentID)
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `SELECT t.id,t.item_id FROM evaluation_trials t WHERE t.experiment_id=$1 AND t.state='scored'
		ORDER BY t.item_id,t.sample_no`, ref.ExperimentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string][]evidence.Score)
	for rows.Next() {
		var id, item string
		if err := rows.Scan(&id, &item); err != nil {
			return nil, err
		}
		out[item] = append(out[item], results[id]...)
	}
	return out, rows.Err()
}

func projectedItems(ctx context.Context, tx pgx.Tx, experiment string, scores map[string]map[string]MetricResult) ([]evidence.ProjectedItem, error) {
	rows, err := tx.Query(ctx, `SELECT item_id,revision_id,trace_id FROM evaluation_items WHERE experiment_id=$1 ORDER BY ordinal`, experiment)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (evidence.ProjectedItem, error) {
		var item evidence.ProjectedItem
		if err := row.Scan(&item.ItemID, &item.RevisionID, &item.TraceID); err != nil {
			return item, err
		}
		item.Scores = make(map[string]evidence.Aggregate, len(scores[item.ItemID]))
		for name, score := range scores[item.ItemID] {
			item.Scores[name] = evidence.Aggregate{Value: score.Value, Valid: score.Valid, Planned: score.Expected, Missing: score.Missing}
		}
		return item, nil
	})
}
