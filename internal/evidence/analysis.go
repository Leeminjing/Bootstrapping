package evidence

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"bootstrapping/internal/domainerr"
	"github.com/jackc/pgx/v5"
)

func (s *Service) GetTrace(ctx context.Context, project, trace string) (Trace, error) {
	var experiment string
	err := s.db.QueryRow(ctx, `SELECT coalesce(experiment_id,'') FROM evidence_traces
		WHERE project_id=$1 AND trace_id=$2`, project, trace).Scan(&experiment)
	if errors.Is(err, pgx.ErrNoRows) {
		return Trace{}, fmt.Errorf("%w: trace", domainerr.ErrNotFound)
	}
	if err != nil {
		return Trace{}, err
	}
	scope := "trace:" + trace
	if experiment != "" {
		if err := s.requireProjection(ctx, project, experiment); err != nil {
			return Trace{}, err
		}
		scope = "experiment:" + experiment
	}
	records, err := s.readProjection(ctx, project, scope, []string{"trace"}, trace, nil)
	if err != nil {
		return Trace{}, err
	}
	if len(records) == 0 {
		return Trace{}, fmt.Errorf("%w: trace is awaiting projection", domainerr.ErrUnavailable)
	}
	var result Trace
	if err := json.Unmarshal([]byte(records[0].Payload), &result); err != nil {
		return Trace{}, err
	}
	observations, err := s.readProjection(ctx, project, scope, []string{"observation"}, "", []string{trace})
	if err != nil {
		return Trace{}, err
	}
	result.Observations = make([]Observation, 0, len(observations))
	for _, record := range observations {
		var observation Observation
		if err := json.Unmarshal([]byte(record.Payload), &observation); err != nil {
			return Trace{}, err
		}
		result.Observations = append(result.Observations, observation)
	}
	sort.Slice(result.Observations, func(i, j int) bool {
		left, right := result.Observations[i], result.Observations[j]
		if left.StartTime.Equal(right.StartTime) {
			return left.ID < right.ID
		}
		return left.StartTime.Before(right.StartTime)
	})
	return result, nil
}

func (s *Service) listTraceHeads(ctx context.Context, project, cursor string, limit int) ([]Trace, error) {
	rows, err := s.db.Query(ctx, `SELECT trace_id, coalesce(experiment_id,''), coalesce(item_id,''),
		coalesce(revision_id,''), name, data, created_at
		FROM evidence_traces WHERE project_id=$1 AND ($2='' OR
			(created_at,trace_id) < (SELECT created_at,trace_id FROM evidence_traces WHERE project_id=$1 AND trace_id=$2))
		ORDER BY created_at DESC, trace_id DESC LIMIT $3`, project, cursor, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	results := make([]Trace, 0)
	for rows.Next() {
		var trace Trace
		if err := rows.Scan(&trace.ID, &trace.ExperimentID, &trace.ItemID,
			&trace.RevisionID, &trace.Name, &trace.Data, &trace.CreatedAt); err != nil {
			return nil, err
		}
		results = append(results, trace)
	}
	return results, rows.Err()
}

func (s *Service) GetTrialEvidence(ctx context.Context, project, experiment, item, trial string) (TrialEvidence, error) {
	if err := s.requireProjection(ctx, project, experiment); err != nil {
		return TrialEvidence{}, err
	}
	items, err := s.projectedItems(ctx, project, experiment, item)
	if err != nil {
		return TrialEvidence{}, err
	}
	projected, ok := items[item]
	if !ok {
		return TrialEvidence{}, fmt.Errorf("%w: experiment item", domainerr.ErrNotFound)
	}
	scope := "experiment:" + experiment
	records, err := s.readProjection(ctx, project, scope, []string{"trial"}, trial, []string{item})
	if err != nil {
		return TrialEvidence{}, err
	}
	if trial != "" && len(records) == 0 {
		return TrialEvidence{}, fmt.Errorf("%w: trial", domainerr.ErrNotFound)
	}
	trials := make([]TrialResult, 0, len(records))
	positions := make(map[string]int, len(records))
	trialIDs := make([]string, 0, len(records))
	for _, record := range records {
		result := TrialResult{Scores: []Score{}, Artifacts: []Artifact{}}
		if err := json.Unmarshal([]byte(record.Payload), &result); err != nil {
			return TrialEvidence{}, err
		}
		positions[result.TrialID] = len(trials)
		trials = append(trials, result)
		trialIDs = append(trialIDs, result.TrialID)
	}
	const queryWindow = 256
	for start := 0; start < len(trialIDs); start += queryWindow {
		window := trialIDs[start:min(start+queryWindow, len(trialIDs))]
		records, err := s.readProjection(ctx, project, scope, []string{"trial_score", "artifact"}, "", window)
		if err != nil {
			return TrialEvidence{}, err
		}
		for _, record := range records {
			index := positions[record.Parent]
			if record.Kind == "trial_score" {
				var score Score
				if err := json.Unmarshal([]byte(record.Payload), &score); err != nil {
					return TrialEvidence{}, err
				}
				trials[index].Scores = append(trials[index].Scores, score)
			} else {
				var artifact Artifact
				if err := json.Unmarshal([]byte(record.Payload), &artifact); err != nil {
					return TrialEvidence{}, err
				}
				trials[index].Artifacts = append(trials[index].Artifacts, artifact)
			}
		}
	}
	orderTrials(trials)
	return TrialEvidence{Item: projected, Trials: trials}, nil
}

func orderTrials(trials []TrialResult) {
	byID := make(map[string]TrialResult, len(trials))
	depth := make(map[string]int, len(trials))
	for _, trial := range trials {
		byID[trial.TrialID] = trial
	}
	for _, trial := range trials {
		var chain []string
		current := trial
		for current.TrialID != "" && depth[current.TrialID] == 0 {
			chain = append(chain, current.TrialID)
			current = byID[current.RetryOf]
		}
		base := depth[current.TrialID]
		for index, id := range chain {
			depth[id] = base + len(chain) - index
		}
	}
	sort.Slice(trials, func(i, j int) bool {
		left, right := trials[i], trials[j]
		if left.Sample != right.Sample {
			return left.Sample < right.Sample
		}
		if depth[left.TrialID] != depth[right.TrialID] {
			return depth[left.TrialID] < depth[right.TrialID]
		}
		return left.TrialID < right.TrialID
	})
}

func (s *Service) CompareExperiments(ctx context.Context, project, candidate, baseline string) (Comparison, error) {
	if candidate == "" || baseline == "" {
		return Comparison{}, fmt.Errorf("%w: candidate and baseline are required", domainerr.ErrInvalid)
	}
	if err := s.requireProjection(ctx, project, candidate); err != nil {
		return Comparison{}, err
	}
	if err := s.requireProjection(ctx, project, baseline); err != nil {
		return Comparison{}, err
	}
	candidatePlan, err := s.projectedPlan(ctx, project, candidate)
	if err != nil {
		return Comparison{}, err
	}
	baselinePlan, err := s.projectedPlan(ctx, project, baseline)
	if err != nil {
		return Comparison{}, err
	}
	candidateItems, err := s.projectedItems(ctx, project, candidate, "")
	if err != nil {
		return Comparison{}, err
	}
	baselineItems, err := s.projectedItems(ctx, project, baseline, "")
	if err != nil {
		return Comparison{}, err
	}
	return Comparison{CandidateID: candidate, BaselineID: baseline, Comparable: candidatePlan == baselinePlan,
		Items: alignItems(candidateItems, baselineItems)}, nil
}

func alignItems(candidate, baseline map[string]ProjectedItem) []ItemComparison {
	items := make([]ItemComparison, 0, len(baseline)+len(candidate))
	for id, current := range candidate {
		row := ItemComparison{ItemID: id, RevisionID: current.RevisionID, Candidate: &current, Deltas: map[string]float64{}}
		if reference, ok := baseline[id]; ok {
			row.Baseline = &reference
			if reference.RevisionID == current.RevisionID {
				for metric, cand := range current.Scores {
					ref := reference.Scores[metric]
					if cand.Value != nil && ref.Value != nil {
						delta := *cand.Value - *ref.Value
						if finite(delta) {
							row.Deltas[metric] = delta
						}
					}
				}
			}
		}
		items = append(items, row)
	}
	for id, reference := range baseline {
		if _, ok := candidate[id]; !ok {
			items = append(items, ItemComparison{ItemID: id, RevisionID: reference.RevisionID,
				Baseline: &reference, Deltas: map[string]float64{}})
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ItemID < items[j].ItemID })
	return items
}

func (s *Service) projectedPlan(ctx context.Context, project, experiment string) (string, error) {
	records, err := s.readProjection(ctx, project, "experiment:"+experiment, []string{"experiment"}, experiment, nil)
	if err != nil {
		return "", err
	}
	if len(records) == 0 {
		return "", fmt.Errorf("%w: experiment plan projection is unavailable", domainerr.ErrUnavailable)
	}
	var result struct {
		PlanDigest string `json:"plan_digest"`
	}
	err = json.Unmarshal([]byte(records[0].Payload), &result)
	return result.PlanDigest, err
}

func (s *Service) projectedItems(ctx context.Context, project, experiment, item string) (map[string]ProjectedItem, error) {
	scope := "experiment:" + experiment
	records, err := s.readProjection(ctx, project, scope, []string{"item"}, item, nil)
	if err != nil {
		return nil, err
	}
	items := make(map[string]ProjectedItem, len(records))
	for _, record := range records {
		projected := ProjectedItem{Scores: make(map[string]Aggregate)}
		if err := json.Unmarshal([]byte(record.Payload), &projected); err != nil {
			return nil, err
		}
		items[projected.ItemID] = projected
	}
	var parents []string
	if item != "" {
		parents = []string{item}
	}
	scores, err := s.readProjection(ctx, project, scope, []string{"item_score"}, "", parents)
	if err != nil {
		return nil, err
	}
	for _, record := range scores {
		var score struct {
			Metric string `json:"metric"`
			Aggregate
		}
		if err := json.Unmarshal([]byte(record.Payload), &score); err != nil {
			return nil, err
		}
		if projected, ok := items[record.Parent]; ok {
			projected.Scores[score.Metric] = score.Aggregate
		}
	}
	return items, nil
}

func (s *Service) requireProjection(ctx context.Context, project, experiment string) error {
	var ready bool
	err := s.db.QueryRow(ctx, `SELECT projected_at IS NOT NULL FROM evidence_experiment_analyses
		WHERE project_id=$1 AND experiment_id=$2`, project, experiment).Scan(&ready)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: experiment analysis", domainerr.ErrNotFound)
	}
	if err == nil && !ready {
		return fmt.Errorf("%w: experiment analysis is awaiting projection", domainerr.ErrUnavailable)
	}
	return err
}

func (s *Service) readProjection(ctx context.Context, project, scope string, kinds []string, id string, parents []string) ([]projectedRecord, error) {
	if s.analytics == nil {
		return nil, fmt.Errorf("%w: ClickHouse is unavailable", domainerr.ErrUnavailable)
	}
	query := `SELECT kind,record_id,parent_id,payload FROM touchstone_evidence FINAL WHERE project_id=? AND scope=?
		AND kind IN (` + placeholders(len(kinds)) + ")"
	params := []any{project, scope}
	for _, kind := range kinds {
		params = append(params, kind)
	}
	if id != "" {
		query += " AND record_id=?"
		params = append(params, id)
	}
	if len(parents) != 0 {
		query += " AND parent_id IN (" + placeholders(len(parents)) + ")"
		for _, parent := range parents {
			params = append(params, parent)
		}
	}
	query += " ORDER BY kind,record_id"
	timeout, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := s.analytics.conn.Query(timeout, query, params...)
	if err != nil {
		return nil, fmt.Errorf("%w: query Touchstone evidence: %w", domainerr.ErrUnavailable, err)
	}
	defer rows.Close()
	var records []projectedRecord
	for rows.Next() {
		var record projectedRecord
		if err := rows.Scan(&record.Kind, &record.ID, &record.Parent, &record.Payload); err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}
