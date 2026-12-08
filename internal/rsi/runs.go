package rsi

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"bootstrapping/internal/httpapi"

	"github.com/jackc/pgx/v5"
)

func (s *Service) StartOptimizationRun(ctx context.Context, project string, in StartInput) (Run, error) {
	if err := validateStart(in); err != nil {
		return Run{}, err
	}
	key := runKey{Project: project, ID: stableID("run", project, in.IdempotencyKey)}
	if existing, err := s.matchRun(ctx, key, in); !errors.Is(err, httpapi.ErrNotFound) {
		return existing, err
	}
	plan, err := s.eval.FreezeEvaluationPlan(ctx, project, in.Experiment)
	if err != nil {
		return Run{}, err
	}
	for item := range in.Acceptance.CriticalItems {
		found := false
		for _, frozen := range plan.Items {
			if frozen.ID == item {
				found = true
				break
			}
		}
		if !found {
			return Run{}, invalid("critical item is absent from the frozen evaluation plan: " + item)
		}
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return Run{}, err
	}
	defer tx.Rollback(context.Background())
	if err := lockAgent(ctx, tx, project, in.AgentID); err != nil {
		return Run{}, err
	}
	var ref string
	if err := tx.QueryRow(ctx, "SELECT version_id FROM rsi_agent_references WHERE project_id=$1 AND agent_id=$2 FOR SHARE", project, in.AgentID).Scan(&ref); err != nil {
		return Run{}, rowError(err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO rsi_runs(project_id,run_id,agent_id,reference_version_id,request_key,request,plan)
		VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (project_id,request_key) DO NOTHING`,
		project, key.ID, in.AgentID, ref, in.IdempotencyKey, in, plan)
	if err != nil {
		return Run{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Run{}, err
	}
	return s.matchRun(ctx, key, in)
}

func validateStart(in StartInput) error {
	if strings.TrimSpace(in.AgentID) == "" || strings.TrimSpace(in.OptimizerRef) == "" || strings.TrimSpace(in.IdempotencyKey) == "" {
		return invalid("agent_id, a fixed optimizer_ref and idempotency_key are required")
	}
	b := in.Budget
	if b.Proposals < 1 || b.Proposals > math.MaxInt32 || b.Cells < 1 || b.Cells > math.MaxInt32 ||
		b.ModelTokens < 1 || b.ModelTokens > math.MaxInt32 || b.BuildSeconds < 1 ||
		b.BuildSeconds > int64(math.MaxInt64/time.Second)-300 {
		return invalid("proposal, Cell, model token and build time budgets must be positive and within supported numeric ranges")
	}
	a := in.Acceptance
	if strings.TrimSpace(a.Metric) == "" || (a.Direction != "maximize" && a.Direction != "minimize") ||
		!finite(a.MinimumCoverage) || a.MinimumCoverage <= 0 || a.MinimumCoverage > 1 ||
		!finite(a.MinimumImprovement) || a.MinimumImprovement < 0 {
		return invalid("specify a metric, maximize or minimize, coverage in (0,1], and a nonnegative improvement")
	}
	for item, threshold := range a.CriticalItems {
		if strings.TrimSpace(item) == "" || !finite(threshold) {
			return invalid("critical items must use nonempty IDs and finite thresholds")
		}
	}
	return nil
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func (s *Service) matchRun(ctx context.Context, key runKey, in StartInput) (Run, error) {
	var matches bool
	if err := s.db.QueryRow(ctx, "SELECT request=$3::jsonb FROM rsi_runs WHERE project_id=$1 AND run_id=$2", key.Project, key.ID, in).Scan(&matches); err != nil {
		return Run{}, rowError(err)
	}
	if !matches {
		return Run{}, conflict("idempotency key is already used for a different optimization")
	}
	return s.GetOptimizationRun(ctx, key.Project, key.ID)
}

func (s *Service) GetOptimizationRun(ctx context.Context, project, id string) (Run, error) {
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Run{}, err
	}
	defer tx.Rollback(context.Background())
	run, err := scanRun(tx.QueryRow(ctx, "SELECT "+runColumns+" FROM rsi_runs WHERE project_id=$1 AND run_id=$2", project, id))
	if err != nil {
		return Run{}, err
	}
	key := runKey{Project: project, ID: id}
	if run.Proposals, err = loadProposals(ctx, tx, key); err != nil {
		return Run{}, err
	}
	if run.Experiments, err = loadExperiments(ctx, tx, key); err != nil {
		return Run{}, err
	}
	decision, err := scanDecision(tx.QueryRow(ctx, "SELECT "+decisionColumns+" FROM rsi_version_decisions WHERE project_id=$1 AND run_id=$2", project, id))
	if err == nil {
		run.Decision = &decision
	} else if !errors.Is(err, httpapi.ErrNotFound) {
		return Run{}, err
	}
	return run.Run, tx.Commit(ctx)
}

func (s *Service) ListOptimizationRuns(ctx context.Context, project, agent, cursor string, limit int) (Page[Run], error) {
	response := Page[Run]{Items: []Run{}}
	rows, err := s.db.Query(ctx, "SELECT "+runColumns+` FROM rsi_runs WHERE project_id=$1
		AND ($2='' OR agent_id=$2) AND run_id>$3 ORDER BY run_id LIMIT $4`, project, agent, cursor, limit+1)
	if err != nil {
		return response, err
	}
	defer rows.Close()
	for rows.Next() {
		record, err := scanRun(rows)
		if err != nil {
			return response, err
		}
		response.Items = append(response.Items, record.Run)
	}
	if len(response.Items) > limit {
		response.Items = response.Items[:limit]
		response.NextCursor = response.Items[limit-1].ID
	}
	return response, rows.Err()
}

func (s *Service) CancelOptimizationRun(ctx context.Context, project, id string) (Run, error) {
	command, err := s.db.Exec(ctx, `UPDATE rsi_runs SET state='cancelling', updated_at=clock_timestamp()
		WHERE project_id=$1 AND run_id=$2 AND state IN ('building','evaluating')`, project, id)
	if err != nil {
		return Run{}, err
	}
	run, err := s.GetOptimizationRun(ctx, project, id)
	if err == nil && command.RowsAffected() == 0 && run.State == "completed" {
		return Run{}, conflict("optimization is already completed")
	}
	return run, err
}

const runColumns = "run_id,agent_id,reference_version_id,state,request,plan,started_build_at,proposals_generated,cells_used,tokens_used,build_error,created_at,updated_at"

func scanRun(row rowScanner) (runRecord, error) {
	var record runRecord
	err := row.Scan(&record.ID, &record.AgentID, &record.ReferenceVersionID, &record.State,
		&record.Input, &record.Plan, &record.BuildFrom, &record.Generated, &record.CellsUsed, &record.TokensUsed,
		&record.BuildError, &record.CreatedAt, &record.UpdatedAt)
	record.OptimizerRef = record.Input.OptimizerRef
	record.Budget = record.Input.Budget
	record.Acceptance = record.Input.Acceptance
	record.Proposals = []Proposal{}
	record.Experiments = []ExperimentLink{}
	return record, rowError(err)
}

type queryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func loadProposals(ctx context.Context, q queryer, key runKey) ([]Proposal, error) {
	list := []Proposal{}
	rows, err := q.Query(ctx, `SELECT proposal_id,position,proposal,state,session_id,candidate_version_id,error
		FROM rsi_proposals WHERE project_id=$1 AND run_id=$2 ORDER BY position`, key.Project, key.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var p Proposal
		if err := rows.Scan(&p.ID, &p.Position, &p.ProposalSpec, &p.State, &p.SessionID, &p.CandidateVersionID, &p.Error); err != nil {
			return nil, err
		}
		list = append(list, p)
	}
	return list, rows.Err()
}

func loadExperiments(ctx context.Context, q queryer, key runKey) ([]ExperimentLink, error) {
	list := []ExperimentLink{}
	rows, err := q.Query(ctx, `SELECT experiment_id,role,version_id,created_by_run,submit_key
		FROM rsi_experiments WHERE project_id=$1 AND run_id=$2 ORDER BY role,version_id`, key.Project, key.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var link ExperimentLink
		if err := rows.Scan(&link.ID, &link.Role, &link.VersionID, &link.CreatedByRun, &link.submitKey); err != nil {
			return nil, err
		}
		list = append(list, link)
	}
	return list, rows.Err()
}

func (s *Service) run(ctx context.Context, key runKey) (runRecord, error) {
	return scanRun(s.db.QueryRow(ctx, "SELECT "+runColumns+" FROM rsi_runs WHERE project_id=$1 AND run_id=$2", key.Project, key.ID))
}

func runForUpdate(ctx context.Context, tx pgx.Tx, key runKey) (runRecord, error) {
	return scanRun(tx.QueryRow(ctx, "SELECT "+runColumns+" FROM rsi_runs WHERE project_id=$1 AND run_id=$2 FOR UPDATE", key.Project, key.ID))
}

func (r runRecord) deadline() time.Time {
	if r.BuildFrom == nil {
		return time.Time{}
	}
	return r.BuildFrom.Add(time.Duration(r.Budget.BuildSeconds) * time.Second)
}
