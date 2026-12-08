package evidence

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// BlobStore stores raw evidence and version bundles by content hash within a project.
type BlobStore interface {
	Put(ctx context.Context, project string, data []byte) (digest string, err error)
	Get(ctx context.Context, project, digest string) ([]byte, error)
}

type Service struct {
	db        *pgxpool.Pool
	blobs     BlobStore
	analytics *Analytics
}

func New(db *pgxpool.Pool, blobs BlobStore, analytics *Analytics) *Service {
	return &Service{db: db, blobs: blobs, analytics: analytics}
}

type Trace struct {
	ID           string          `json:"trace_id"`
	ExperimentID string          `json:"experiment_id,omitempty"`
	ItemID       string          `json:"item_id,omitempty"`
	RevisionID   string          `json:"revision_id,omitempty"`
	Name         string          `json:"name"`
	Data         json.RawMessage `json:"data,omitempty"`
	CreatedAt    time.Time       `json:"created_at,omitzero"`
	Observations []Observation   `json:"observations,omitempty"`
}

type Observation struct {
	ID        string          `json:"observation_id"`
	ParentID  string          `json:"parent_observation_id,omitempty"`
	Kind      string          `json:"kind"`
	Name      string          `json:"name"`
	StartTime time.Time       `json:"start_time,omitzero"`
	EndTime   *time.Time      `json:"end_time,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
}

type Score struct {
	ID          string  `json:"score_id,omitempty"`
	Metric      string  `json:"metric"`
	Value       float64 `json:"value"`
	VerifierRef string  `json:"verifier_ref"`
}

type Artifact struct {
	Key         string `json:"key"`
	ContentType string `json:"content_type"`
	SHA256      string `json:"sha256"`
	Size        int64  `json:"size"`
	Data        []byte `json:"-"`
}

type TrialResult struct {
	ProjectID    string          `json:"-"`
	ExperimentID string          `json:"-"`
	ItemID       string          `json:"-"`
	TraceID      string          `json:"trace_id"`
	TrialID      string          `json:"trial_id"`
	RetryOf      string          `json:"retry_of,omitempty"`
	Sample       int             `json:"sample"`
	Status       string          `json:"status"`
	StartedAt    time.Time       `json:"started_at,omitzero"`
	FinishedAt   *time.Time      `json:"finished_at,omitempty"`
	Error        string          `json:"error,omitempty"`
	Output       json.RawMessage `json:"output,omitempty"`
	Scores       []Score         `json:"scores"`
	Observations []Observation   `json:"observations,omitempty"`
	Artifacts    []Artifact      `json:"artifacts"`
	Recording    string          `json:"-"`
}

type Aggregate struct {
	ScoreID string   `json:"score_id,omitempty"`
	Value   *float64 `json:"value"`
	Valid   int      `json:"valid"`
	Planned int      `json:"planned"`
	Missing int      `json:"missing"`
}

type ProjectedItem struct {
	ItemID     string               `json:"item_id"`
	RevisionID string               `json:"revision_id"`
	TraceID    string               `json:"trace_id"`
	Scores     map[string]Aggregate `json:"scores"`
}

type Projection struct {
	ProjectID    string
	ExperimentID string
	PlanDigest   string
	Items        []ProjectedItem
}

type TrialEvidence struct {
	Item   ProjectedItem `json:"item"`
	Trials []TrialResult `json:"trials"`
}

type Comparison struct {
	CandidateID string           `json:"candidate_id"`
	BaselineID  string           `json:"baseline_id"`
	Comparable  bool             `json:"comparable"`
	Items       []ItemComparison `json:"items"`
}

type ItemComparison struct {
	ItemID     string             `json:"item_id"`
	RevisionID string             `json:"revision_id"`
	Candidate  *ProjectedItem     `json:"candidate,omitempty"`
	Baseline   *ProjectedItem     `json:"baseline,omitempty"`
	Deltas     map[string]float64 `json:"deltas"`
}
