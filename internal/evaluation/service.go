package evaluation

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"time"

	"bootstrapping/internal/catalog"
	"bootstrapping/internal/domainerr"
	"bootstrapping/internal/evidence"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrPending = errors.New("experiment results have not been archived")

type Experiment struct {
	ID               string     `json:"id"`
	ProjectID        string     `json:"project_id"`
	JobID            string     `json:"job_id"`
	AgentRef         string     `json:"agent_ref"`
	State            string     `json:"state"`
	Plan             FrozenPlan `json:"plan"`
	Revision         int64      `json:"revision"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
	AnalysisReady    bool       `json:"analysis_ready"`
	CompletedSamples int64      `json:"completed_samples"`
	TotalSamples     int64      `json:"total_samples"`
}

type MetricResult struct {
	Value    *float64 `json:"value"`
	Valid    int      `json:"valid"`
	Expected int      `json:"expected"`
	Missing  int      `json:"missing"`
}

type ArchivedResult struct {
	ExperimentID string                             `json:"experiment_id"`
	Cancelled    bool                               `json:"cancelled"`
	Scores       map[string]MetricResult            `json:"scores"`
	Items        map[string]map[string]MetricResult `json:"items"`
	ItemCoverage map[string]MetricResult            `json:"item_coverage"`
}

type Evidence interface {
	CreateExperimentTrace(context.Context, pgx.Tx, string, string, string, string) (string, error)
	PrepareTrial(context.Context, evidence.TrialResult) (evidence.TrialResult, error)
	ArchiveTrialResult(context.Context, pgx.Tx, evidence.TrialResult) error
	ReadExperimentTrialScores(context.Context, pgx.Tx, string, string) (map[string][]evidence.Score, error)
	FinalizeExperiment(context.Context, pgx.Tx, evidence.Projection) error
	AnalysisReady(context.Context, string, string) (bool, error)
}

type Execution struct {
	ProjectID    string
	TrialID      string
	Agent        catalog.AgentExecution
	Item         FrozenItem
	Model        string
	ModelOptions []byte
	Timeout      time.Duration
	Deadline     time.Time
}

type Runner interface {
	ExecuteTrial(context.Context, Execution) (RunResult, error)
	ReleaseTrial(context.Context, string, string) error
}

type RunResult struct {
	Output       []byte
	Scores       map[string]float64
	Observations []evidence.Observation
	Artifacts    []evidence.Artifact
	Failure      string
	Retryable    bool
}

type Service struct {
	db       *pgxpool.Pool
	catalog  Catalog
	evidence Evidence
	runner   Runner
}

func New(db *pgxpool.Pool, catalog Catalog, recorder Evidence, runner Runner) *Service {
	return &Service{db: db, catalog: catalog, evidence: recorder, runner: runner}
}

const experimentSelect = `SELECT e.id,e.project_id,j.id,e.agent_ref,e.state,e.plan,e.revision,e.created_at,e.updated_at,j.completed_samples
	FROM evaluation_experiments e JOIN evaluation_jobs j ON j.experiment_id=e.id`

func scanExperiment(row pgx.Row) (Experiment, error) {
	var e Experiment
	err := row.Scan(&e.ID, &e.ProjectID, &e.JobID, &e.AgentRef, &e.State, &e.Plan, &e.Revision, &e.CreatedAt, &e.UpdatedAt, &e.CompletedSamples)
	e.TotalSamples = int64(e.Plan.Samples) * int64(len(e.Plan.Items))
	if errors.Is(err, pgx.ErrNoRows) {
		err = domainerr.ErrNotFound
	}
	return e, err
}

func (s *Service) GetSubmittedExperiment(ctx context.Context, project, key string) (Experiment, error) {
	return scanExperiment(s.db.QueryRow(ctx, experimentSelect+` WHERE e.project_id=$1 AND e.idempotency_key=$2`, project, key))
}

func (s *Service) SubmitExperiment(ctx context.Context, project, key, agentRef string, plan FrozenPlan) (Experiment, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return Experiment{}, err
	}
	defer tx.Rollback(ctx)
	experiment, err := s.SubmitExperimentTx(ctx, tx, project, key, agentRef, plan)
	if err != nil {
		return Experiment{}, err
	}
	return experiment, tx.Commit(ctx)
}

// SubmitExperimentTx shares the acceptance contract with a caller's transaction.
// Bootstrapping uses it to attach its own experiment link in the same commit.
func (s *Service) SubmitExperimentTx(ctx context.Context, tx pgx.Tx, project, key, agentRef string, plan FrozenPlan) (Experiment, error) {
	requestDigest, err := digest([]string{agentRef, plan.Fingerprint})
	if err != nil {
		return Experiment{}, err
	}
	return s.submit(ctx, tx, project, key, agentRef, requestDigest, plan)
}

func (s *Service) submit(ctx context.Context, tx pgx.Tx, project, key, agentRef, requestDigest string, plan FrozenPlan) (Experiment, error) {
	if strings.TrimSpace(key) == "" || len(key) > 512 || strings.TrimSpace(agentRef) == "" || len(plan.Items) == 0 {
		return Experiment{}, invalid("a fixed agent, a bounded idempotency key and a nonempty plan are required")
	}
	if prior, found, err := submitted(ctx, tx, project, key, requestDigest); found || err != nil {
		return prior, err
	}
	planDigest, err := planFingerprint(plan)
	if err != nil {
		return Experiment{}, err
	}
	if planDigest != plan.Fingerprint {
		return Experiment{}, invalid("the frozen plan fingerprint does not match its contents")
	}
	agent, err := s.catalog.ResolveAgentExecutionTx(ctx, tx, project, agentRef)
	if err != nil {
		return Experiment{}, err
	}
	experimentID := "ex_" + rand.Text()
	jobID := "job_" + rand.Text()
	tag, err := tx.Exec(ctx, `
		INSERT INTO evaluation_experiments(id,project_id,idempotency_key,request_digest,plan_digest,plan,agent_ref,agent_execution,state)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,'waiting')
		ON CONFLICT(project_id,idempotency_key) DO NOTHING`, experimentID, project, key, requestDigest, plan.Fingerprint, plan, agentRef, agent)
	if err != nil {
		return Experiment{}, err
	}
	if tag.RowsAffected() == 0 {
		e, _, err := submitted(ctx, tx, project, key, requestDigest)
		return e, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO evaluation_jobs(id,project_id,experiment_id,state) VALUES($1,$2,$3,'queued')`, jobID, project, experimentID); err != nil {
		return Experiment{}, err
	}
	for ordinal, item := range plan.Items {
		traceID, err := s.evidence.CreateExperimentTrace(ctx, tx, project, experimentID, item.ID, item.RevisionID)
		if err != nil {
			return Experiment{}, err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO evaluation_items(project_id,experiment_id,item_id,revision_id,trace_id,ordinal)
			VALUES($1,$2,$3,$4,$5,$6)`, project, experimentID, item.ID, item.RevisionID, traceID, ordinal); err != nil {
			return Experiment{}, err
		}
	}
	return scanExperiment(tx.QueryRow(ctx, experimentSelect+` WHERE e.project_id=$1 AND e.id=$2`, project, experimentID))
}

func submitted(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, project, key, requestDigest string) (Experiment, bool, error) {
	var stored string
	err := db.QueryRow(ctx, `SELECT request_digest FROM evaluation_experiments WHERE project_id=$1 AND idempotency_key=$2`, project, key).Scan(&stored)
	if errors.Is(err, pgx.ErrNoRows) {
		return Experiment{}, false, nil
	}
	if err != nil {
		return Experiment{}, false, err
	}
	if stored != requestDigest {
		return Experiment{}, true, fmt.Errorf("%w: the idempotency key was already used with a different experiment request", domainerr.ErrConflict)
	}
	e, err := scanExperiment(db.QueryRow(ctx, experimentSelect+` WHERE e.project_id=$1 AND e.idempotency_key=$2`, project, key))
	return e, true, err
}

func (s *Service) ListExperiments(ctx context.Context, project, after string, limit int) ([]Experiment, error) {
	rows, err := s.db.Query(ctx, experimentSelect+` WHERE e.project_id=$1
		AND ($2='' OR (e.created_at,e.id) < (SELECT next.created_at,next.id FROM evaluation_experiments next WHERE next.project_id=$1 AND next.id=$2))
		ORDER BY e.created_at DESC,e.id DESC LIMIT $3`, project, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list := []Experiment{}
	for rows.Next() {
		item, err := scanExperiment(rows)
		if err != nil {
			return nil, err
		}
		list = append(list, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range list {
		if err := s.refreshAnalysis(ctx, &list[i]); err != nil {
			return nil, err
		}
	}
	return list, nil
}

func (s *Service) GetExperimentProgress(ctx context.Context, project, id string) (Experiment, error) {
	e, err := scanExperiment(s.db.QueryRow(ctx, experimentSelect+` WHERE e.project_id=$1 AND e.id=$2`, project, id))
	if err != nil {
		return Experiment{}, err
	}
	err = s.refreshAnalysis(ctx, &e)
	return e, err
}

func (s *Service) refreshAnalysis(ctx context.Context, e *Experiment) error {
	if e.State != "awaiting_analysis" && e.State != "cancelled" {
		return nil
	}
	ready, err := s.evidence.AnalysisReady(ctx, e.ProjectID, e.ID)
	if err != nil {
		return err
	}
	e.AnalysisReady = ready
	if ready && e.State == "awaiting_analysis" {
		e.State = "analyzable"
		e.Revision++
	}
	return nil
}

func (s *Service) CancelJob(ctx context.Context, project, id string) error {
	tag, err := s.db.Exec(ctx, `UPDATE evaluation_jobs SET cancel_requested=cancel_requested OR state IN ('queued','running')
		WHERE project_id=$1 AND experiment_id=$2`, project, id)
	if err == nil && tag.RowsAffected() == 0 {
		err = domainerr.ErrNotFound
	}
	return err
}

func (s *Service) GetArchivedResult(ctx context.Context, project, id string) (ArchivedResult, error) {
	var result *ArchivedResult
	err := s.db.QueryRow(ctx, `SELECT result FROM evaluation_experiments WHERE project_id=$1 AND id=$2`, project, id).Scan(&result)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ArchivedResult{}, domainerr.ErrNotFound
	case err != nil:
		return ArchivedResult{}, err
	case result == nil:
		return ArchivedResult{}, ErrPending
	default:
		return *result, nil
	}
}

func (s *Service) FindComparableBaseline(ctx context.Context, project, agentRef string, plan FrozenPlan, metric string, minCoverage float64) (ArchivedResult, error) {
	rows, err := s.db.Query(ctx, `SELECT result FROM evaluation_experiments
		WHERE project_id=$1 AND agent_ref=$2 AND plan_digest=$3 AND state='awaiting_analysis'
		ORDER BY created_at DESC,id DESC`, project, agentRef, plan.Fingerprint)
	if err != nil {
		return ArchivedResult{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var result ArchivedResult
		if err := rows.Scan(&result); err != nil {
			return ArchivedResult{}, err
		}
		value := result.Scores[metric]
		if !result.Cancelled && value.Value != nil && value.Expected > 0 &&
			float64(value.Valid)/float64(value.Expected) >= minCoverage {
			return result, nil
		}
	}
	if err := rows.Err(); err != nil {
		return ArchivedResult{}, err
	}
	return ArchivedResult{}, domainerr.ErrNotFound
}
