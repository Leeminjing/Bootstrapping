package rsi

import (
	"context"
	"errors"

	"bootstrapping/internal/evaluation"
	"bootstrapping/internal/httpapi"
)

func (s *Service) FreezeCandidates(ctx context.Context, key runKey) ([]Proposal, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.Background())
	run, err := runForUpdate(ctx, tx, key)
	if err != nil {
		return nil, err
	}
	if run.State == "cancelling" || run.State == "cancelled" {
		return nil, errCancelled
	}
	proposals, err := loadProposals(ctx, tx, key)
	if err != nil {
		return nil, err
	}
	candidates := []Proposal{}
	for _, proposal := range proposals {
		if !terminalProposal(proposal.State) {
			return nil, errors.New("cannot freeze candidate list while proposals are active")
		}
		if proposal.CandidateVersionID != nil {
			candidates = append(candidates, proposal)
		}
	}
	if len(candidates) > 0 && run.State == "building" {
		if _, err := tx.Exec(ctx, "UPDATE rsi_runs SET state='evaluating',updated_at=clock_timestamp() WHERE project_id=$1 AND run_id=$2", key.Project, key.ID); err != nil {
			return nil, err
		}
	}
	return candidates, tx.Commit(ctx)
}

func (s *Service) ResolveBaseline(ctx context.Context, key runKey, record runRecord) error {
	link, err := s.readExperimentLink(ctx, key, "baseline", record.ReferenceVersionID)
	if err == nil && link.ID != nil {
		return nil
	}
	if err == nil {
		return s.submitExperiment(ctx, key, record, link)
	}
	if !errors.Is(err, httpapi.ErrNotFound) {
		return err
	}
	ref := agentRef(record.AgentID, record.ReferenceVersionID)
	match, err := s.eval.FindComparableBaseline(ctx, key.Project, ref, record.Plan, record.Acceptance.Metric, record.Acceptance.MinimumCoverage)
	if err != nil && !errors.Is(err, httpapi.ErrNotFound) {
		return err
	}
	link = ExperimentLink{Role: "baseline", VersionID: record.ReferenceVersionID, CreatedByRun: true}
	if err == nil {
		link.ID, link.CreatedByRun = &match.ExperimentID, false
	}
	link, err = s.reserveExperiment(ctx, key, link)
	if err != nil || link.ID != nil {
		return err
	}
	return s.submitExperiment(ctx, key, record, link)
}

func (s *Service) EvaluateCandidates(ctx context.Context, key runKey, record runRecord, candidates []Proposal) error {
	for _, proposal := range candidates {
		link, err := s.reserveExperiment(ctx, key, ExperimentLink{
			Role: "candidate", VersionID: *proposal.CandidateVersionID, CreatedByRun: true,
		})
		if err != nil {
			return err
		}
		if link.ID == nil {
			if err := s.submitExperiment(ctx, key, record, link); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Service) reserveExperiment(ctx context.Context, key runKey, link ExperimentLink) (ExperimentLink, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return ExperimentLink{}, err
	}
	defer tx.Rollback(context.Background())
	run, err := runForUpdate(ctx, tx, key)
	if err != nil {
		return ExperimentLink{}, err
	}
	if run.State != "evaluating" {
		return ExperimentLink{}, errCancelled
	}
	submitKey := stableID("run-experiment", key.Project, key.ID, link.Role, link.VersionID)
	_, err = tx.Exec(ctx, `INSERT INTO rsi_experiments(project_id,run_id,role,version_id,experiment_id,submit_key,created_by_run)
		VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (project_id,run_id,role,version_id) DO NOTHING`,
		key.Project, key.ID, link.Role, link.VersionID, link.ID, submitKey, link.CreatedByRun)
	if err != nil {
		return ExperimentLink{}, err
	}
	link, err = scanExperimentLink(tx.QueryRow(ctx, experimentLinkQuery, key.Project, key.ID, link.Role, link.VersionID))
	if err != nil {
		return ExperimentLink{}, err
	}
	return link, tx.Commit(ctx)
}

func (s *Service) submitExperiment(ctx context.Context, key runKey, record runRecord, link ExperimentLink) error {
	// The experiment and its link must commit together. A cancellation that
	// takes the run lock either sees the linked job or closes the slot first.
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	current, err := runForUpdate(ctx, tx, key)
	if err != nil {
		return err
	}
	if current.State != "evaluating" {
		return errCancelled
	}
	ref := agentRef(record.AgentID, link.VersionID)
	result, err := s.eval.SubmitExperimentTx(ctx, tx, key.Project, link.submitKey, ref, record.Plan)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE rsi_experiments SET experiment_id=$5
		WHERE project_id=$1 AND run_id=$2 AND role=$3 AND version_id=$4`,
		key.Project, key.ID, link.Role, link.VersionID, result.ID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

const experimentLinkQuery = `SELECT experiment_id,role,version_id,created_by_run,submit_key
	FROM rsi_experiments WHERE project_id=$1 AND run_id=$2 AND role=$3 AND version_id=$4`

func scanExperimentLink(row rowScanner) (ExperimentLink, error) {
	var link ExperimentLink
	err := row.Scan(&link.ID, &link.Role, &link.VersionID, &link.CreatedByRun, &link.submitKey)
	return link, rowError(err)
}

func (s *Service) readExperimentLink(ctx context.Context, key runKey, role, version string) (ExperimentLink, error) {
	return scanExperimentLink(s.db.QueryRow(ctx, experimentLinkQuery, key.Project, key.ID, role, version))
}

type candidateResult struct {
	VersionID string
	Result    evaluation.ArchivedResult
}

type selection struct {
	VersionID string
	Reason    string
}

func SelectCandidate(rules Acceptance, baseline evaluation.ArchivedResult, candidates []candidateResult) selection {
	referenceMetric := baseline.Scores[rules.Metric]
	if baseline.Cancelled || !covered(referenceMetric, rules.MinimumCoverage) {
		return selection{Reason: "reference experiment has insufficient valid scoring coverage"}
	}
	result := selection{Reason: "no candidate meets the frozen acceptance criteria"}
	best := 0.0
	for _, candidate := range candidates {
		metric := candidate.Result.Scores[rules.Metric]
		if candidate.Result.Cancelled || !covered(metric, rules.MinimumCoverage) {
			continue
		}
		gain := *metric.Value - *referenceMetric.Value
		if rules.Direction == "minimize" {
			gain = -gain
		}
		if gain < rules.MinimumImprovement || !meetsFloors(rules, candidate.Result.Items) {
			continue
		}
		if result.VersionID == "" || gain > best {
			best = gain
			result = selection{VersionID: candidate.VersionID, Reason: "candidate meets scoring coverage, improvement and critical item thresholds"}
		}
	}
	return result
}

func covered(m evaluation.MetricResult, threshold float64) bool {
	return m.Expected > 0 && m.Valid > 0 && m.Valid <= m.Expected && m.Value != nil &&
		finite(*m.Value) && float64(m.Valid)/float64(m.Expected) >= threshold
}

func meetsFloors(rules Acceptance, items map[string]map[string]evaluation.MetricResult) bool {
	for item, floor := range rules.CriticalItems {
		metric := items[item][rules.Metric]
		if !covered(metric, 0) {
			return false
		}
		if rules.Direction == "maximize" && *metric.Value < floor || rules.Direction == "minimize" && *metric.Value > floor {
			return false
		}
	}
	return true
}

func (s *Service) compareAndCommit(ctx context.Context, key runKey) (bool, error) {
	run, err := s.run(ctx, key)
	if err != nil {
		return false, err
	}
	switch run.State {
	case "completed", "cancelled":
		return true, nil
	case "cancelling":
		return false, errCancelled
	}
	proposals, err := loadProposals(ctx, s.db, key)
	if err != nil {
		return false, err
	}
	links, err := loadExperiments(ctx, s.db, key)
	if err != nil {
		return false, err
	}
	var baseline evaluation.ArchivedResult
	outcomes := map[string]evaluation.ArchivedResult{}
	experimentIDs := []string{}
	for _, link := range links {
		if link.ID == nil {
			return false, errors.New("experiment reservation was not resolved")
		}
		result, err := s.eval.GetArchivedResult(ctx, key.Project, *link.ID)
		if errors.Is(err, evaluation.ErrPending) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		experimentIDs = append(experimentIDs, *link.ID)
		if link.Role == "baseline" {
			baseline = result
		} else {
			outcomes[link.VersionID] = result
		}
	}
	ordered := []candidateResult{}
	for _, proposal := range proposals {
		if proposal.CandidateVersionID != nil {
			id := *proposal.CandidateVersionID
			ordered = append(ordered, candidateResult{VersionID: id, Result: outcomes[id]})
		}
	}
	chosen := selection{Reason: "no candidate was successfully built"}
	if len(ordered) > 0 {
		chosen = SelectCandidate(run.Acceptance, baseline, ordered)
	} else if run.BuildError != "" {
		chosen.Reason = run.BuildError
	}
	action := "retain"
	if chosen.VersionID != "" {
		action = "adopt"
	}
	_, err = s.CommitVersionDecision(ctx, key.Project, run.AgentID, decisionInput{
		RunID: &key.ID, Expected: run.ReferenceVersionID, Target: chosen.VersionID, Action: action,
		Reason: chosen.Reason, RequestKey: "optimization:" + key.ID, Request: chosen, ExperimentIDs: experimentIDs,
	})
	return err == nil, err
}
