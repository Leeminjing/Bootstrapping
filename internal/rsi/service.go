package rsi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"bootstrapping/internal/catalog"
	"bootstrapping/internal/evaluation"
	"bootstrapping/internal/httpapi"
	"bootstrapping/internal/modelgateway"
	"bootstrapping/internal/sandbox"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/client"
)

type Evaluations interface {
	FreezeEvaluationPlan(context.Context, string, evaluation.PlanInput) (evaluation.FrozenPlan, error)
	SubmitExperimentTx(context.Context, pgx.Tx, string, string, string, evaluation.FrozenPlan) (evaluation.Experiment, error)
	FindComparableBaseline(context.Context, string, string, evaluation.FrozenPlan, string, float64) (evaluation.ArchivedResult, error)
	GetArchivedResult(context.Context, string, string) (evaluation.ArchivedResult, error)
	CancelJob(context.Context, string, string) error
}

type Agents interface {
	RegisterAgentTx(context.Context, pgx.Tx, string, catalog.AgentExecution) (catalog.AgentExecution, error)
	ResolveAgentExecution(context.Context, string, string) (catalog.AgentExecution, error)
}

type BlobStore interface {
	Put(context.Context, string, []byte) (string, error)
	Get(context.Context, string, string) ([]byte, error)
}

type BuildRuntime interface {
	EnsureEnvironment(context.Context, sandbox.Spec) (sandbox.Environment, error)
	ExecuteEnvironment(context.Context, sandbox.Environment, string, sandbox.Request) (sandbox.Result, error)
	ReleaseEnvironment(context.Context, sandbox.Environment) error
}

type Optimizer interface {
	Complete(context.Context, string, []modelgateway.Message, int) (modelgateway.Completion, error)
}

type Service struct {
	db        *pgxpool.Pool
	eval      Evaluations
	agents    Agents
	blobs     BlobStore
	builds    BuildRuntime
	optimizer Optimizer
	temporal  client.Client
	queue     string
}

func New(db *pgxpool.Pool, eval Evaluations, agents Agents, blobs BlobStore, builds BuildRuntime, optimizer Optimizer, temporal client.Client, queue string) *Service {
	return &Service{db: db, eval: eval, agents: agents, blobs: blobs, builds: builds, optimizer: optimizer, temporal: temporal, queue: queue}
}

type Budget struct {
	Proposals    int   `json:"proposals"`
	Cells        int   `json:"cells"`
	ModelTokens  int   `json:"model_tokens"`
	BuildSeconds int64 `json:"build_seconds"`
}

type Acceptance struct {
	Metric             string             `json:"metric"`
	Direction          string             `json:"direction"`
	MinimumImprovement float64            `json:"minimum_improvement"`
	MinimumCoverage    float64            `json:"minimum_coverage"`
	CriticalItems      map[string]float64 `json:"critical_items,omitempty"`
}

type StartInput struct {
	AgentID        string               `json:"agent_id"`
	OptimizerRef   string               `json:"optimizer_ref"`
	Experiment     evaluation.PlanInput `json:"experiment"`
	Budget         Budget               `json:"budget"`
	Acceptance     Acceptance           `json:"acceptance"`
	IdempotencyKey string               `json:"idempotency_key"`
}

type Run struct {
	ID                 string           `json:"run_id"`
	AgentID            string           `json:"agent_id"`
	ReferenceVersionID string           `json:"reference_version_id"`
	OptimizerRef       string           `json:"optimizer_ref"`
	State              string           `json:"state"`
	Budget             Budget           `json:"budget"`
	Acceptance         Acceptance       `json:"acceptance"`
	CellsUsed          int              `json:"cells_used"`
	TokensUsed         int64            `json:"tokens_used"`
	BuildError         string           `json:"build_error,omitempty"`
	Proposals          []Proposal       `json:"proposals"`
	Experiments        []ExperimentLink `json:"experiments"`
	Decision           *VersionDecision `json:"decision,omitempty"`
	CreatedAt          time.Time        `json:"created_at"`
	UpdatedAt          time.Time        `json:"updated_at"`
}

type runRecord struct {
	Run
	Input     StartInput
	Plan      evaluation.FrozenPlan
	BuildFrom *time.Time
	Generated bool
}

type ProposalSpec struct {
	Title        string   `json:"title"`
	Rationale    string   `json:"rationale"`
	AllowedPaths []string `json:"allowed_paths"`
}

type Proposal struct {
	ID       string `json:"proposal_id"`
	Position int    `json:"position"`
	ProposalSpec
	State              string  `json:"state"`
	SessionID          string  `json:"session_id"`
	CandidateVersionID *string `json:"candidate_version_id,omitempty"`
	Error              string  `json:"error,omitempty"`
}

type ExperimentLink struct {
	ID           *string `json:"experiment_id,omitempty"`
	Role         string  `json:"role"`
	VersionID    string  `json:"version_id"`
	CreatedByRun bool    `json:"created_by_run"`
	submitKey    string
}

type Version struct {
	ID       string    `json:"version_id"`
	AgentID  string    `json:"agent_id"`
	AgentRef string    `json:"agent_ref"`
	Parent   *string   `json:"parent_version_id,omitempty"`
	Digest   string    `json:"digest"`
	Image    string    `json:"image"`
	Command  []string  `json:"command"`
	Created  time.Time `json:"created_at"`
}

type VersionDecision struct {
	ID              string    `json:"decision_id"`
	RunID           *string   `json:"run_id,omitempty"`
	Action          string    `json:"action"`
	BeforeVersionID string    `json:"before_version_id"`
	AfterVersionID  string    `json:"after_version_id"`
	Reason          string    `json:"reason"`
	ExperimentIDs   []string  `json:"experiment_ids"`
	CreatedAt       time.Time `json:"created_at"`
}

type Session struct {
	ID            string    `json:"session_id"`
	ProposalID    string    `json:"proposal_id"`
	OptimizerRef  string    `json:"optimizer_ref"`
	State         string    `json:"state"`
	EnvironmentID string    `json:"environment_id,omitempty"`
	CheckpointRef *string   `json:"checkpoint_ref,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
	Cells         []Cell    `json:"cells"`
	NextCursor    int       `json:"next_cursor,omitempty"`
}

type Cell struct {
	Number        int             `json:"cell_no"`
	Code          string          `json:"code"`
	State         string          `json:"state"`
	Stdout        string          `json:"stdout,omitempty"`
	Stderr        string          `json:"stderr,omitempty"`
	Output        json.RawMessage `json:"output,omitempty"`
	Error         string          `json:"error,omitempty"`
	Recoverable   bool            `json:"recoverable"`
	CheckpointRef *string         `json:"checkpoint_ref,omitempty"`
	TranscriptRef *string         `json:"transcript_ref,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
}

type Page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}

type runKey struct {
	Project string
	ID      string
}

type rowScanner interface {
	Scan(...any) error
}

var (
	errCancelled = errors.New("optimization was cancelled")
	errBudget    = errors.New("build budget exhausted")
)

func invalid(message string) error {
	return fmt.Errorf("%w: %s", httpapi.ErrInvalid, message)
}

func conflict(message string) error {
	return fmt.Errorf("%w: %s", httpapi.ErrConflict, message)
}

func rowError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return httpapi.ErrNotFound
	}
	return err
}

func stableID(kind string, parts ...string) string {
	hash := sha256.New()
	for _, part := range parts {
		fmt.Fprintf(hash, "%d:", len(part))
		hash.Write([]byte(part))
	}
	return kind + "-" + hex.EncodeToString(hash.Sum(nil)[:16])
}

func agentRef(agent, version string) string {
	return agent + "@" + version
}
