package evidence

import (
	"context"
	"fmt"

	"bootstrapping/internal/domainerr"
	"github.com/jackc/pgx/v5"
)

// FinalizeExperiment stores official item scores and enqueues projection in
// the same transaction that settles the job.
func (s *Service) FinalizeExperiment(ctx context.Context, tx pgx.Tx, projection Projection) error {
	if projection.ProjectID == "" || projection.ExperimentID == "" || projection.PlanDigest == "" || len(projection.Items) == 0 {
		return fmt.Errorf("%w: incomplete experiment projection", domainerr.ErrInvalid)
	}
	_, err := tx.Exec(ctx, `INSERT INTO evidence_experiment_analyses(project_id, experiment_id, plan_digest)
		VALUES ($1,$2,$3)`, projection.ProjectID, projection.ExperimentID, projection.PlanDigest)
	if err != nil {
		return err
	}
	for _, item := range projection.Items {
		tag, err := tx.Exec(ctx, `INSERT INTO evidence_experiment_items(project_id, experiment_id, item_id, trace_id)
			SELECT project_id, experiment_id, item_id, trace_id FROM evidence_traces
			WHERE project_id=$1 AND experiment_id=$2 AND item_id=$3 AND revision_id=$4 AND trace_id=$5`,
			projection.ProjectID, projection.ExperimentID, item.ItemID, item.RevisionID, item.TraceID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("%w: experiment item does not match its frozen trace", domainerr.ErrConflict)
		}
		for metric, score := range item.Scores {
			if metric == "" || score.Valid < 0 || score.Valid > score.Planned || score.Planned <= 0 ||
				(score.Valid == 0) != (score.Value == nil) || (score.Value != nil && !finite(*score.Value)) {
				return fmt.Errorf("%w: invalid experiment item aggregate", domainerr.ErrInvalid)
			}
			_, err = tx.Exec(ctx, `INSERT INTO evidence_experiment_item_scores(project_id, experiment_id, item_id,
				score_id, metric, value, valid, planned) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
				projection.ProjectID, projection.ExperimentID, item.ItemID,
				recordID("item-score", projection.ExperimentID, item.ItemID, metric),
				metric, score.Value, score.Valid, score.Planned)
			if err != nil {
				return err
			}
		}
	}
	return enqueue(ctx, tx, projection.ProjectID, projection.ExperimentID, "experiment", projection.ExperimentID)
}

func (s *Service) ReadExperimentTrialScores(ctx context.Context, tx pgx.Tx, project, experiment string) (map[string][]Score, error) {
	rows, err := tx.Query(ctx, `SELECT s.trial_id, s.score_id, s.metric, s.value, s.verifier_ref FROM evidence_traces tr
		JOIN evidence_trials t USING (project_id,trace_id)
		JOIN evidence_trial_scores s USING (project_id,trial_id)
		WHERE tr.project_id=$1 AND tr.experiment_id=$2 ORDER BY s.trial_id,s.metric`, project, experiment)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	scores := make(map[string][]Score)
	for rows.Next() {
		var trialID string
		var score Score
		if err := rows.Scan(&trialID, &score.ID, &score.Metric, &score.Value, &score.VerifierRef); err != nil {
			return nil, err
		}
		scores[trialID] = append(scores[trialID], score)
	}
	return scores, rows.Err()
}

func (s *Service) AnalysisReady(ctx context.Context, project, experiment string) (bool, error) {
	var ready bool
	err := s.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM evidence_experiment_analyses
		WHERE project_id=$1 AND experiment_id=$2 AND projected_at IS NOT NULL)`, project, experiment).Scan(&ready)
	return ready, err
}

func enqueue(ctx context.Context, tx pgx.Tx, project, scope, kind, dedupeKey string) error {
	_, err := tx.Exec(ctx, `INSERT INTO evidence_outbox(project_id,scope_id,kind,dedupe_key)
		VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, project, scope, kind, dedupeKey)
	return err
}
