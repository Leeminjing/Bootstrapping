// Package catalog owns project access, immutable execution registrations, and dataset revisions.
package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"bootstrapping/internal/domainerr"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SourceValidator checks that a trace and optional observation belong to the same project.
type SourceValidator interface {
	ValidateSource(ctx context.Context, projectID, traceID, observationID string) error
}

type Service struct {
	pool       *pgxpool.Pool
	sources    SourceValidator
	checkImage func(projectID, image string) error
}

func New(pool *pgxpool.Pool, sources SourceValidator, checkImage func(projectID, image string) error) *Service {
	return &Service{pool: pool, sources: sources, checkImage: checkImage}
}

type Project struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Role      string    `json:"role"`
	CreatedAt time.Time `json:"created_at"`
}

type ProjectAccess struct {
	Subject string `json:"subject"`
	Role    string `json:"role"`
}

type Dataset struct {
	ID           string          `json:"id"`
	Name         string          `json:"name"`
	InputSchema  json.RawMessage `json:"input_schema"`
	OutputSchema json.RawMessage `json:"output_schema"`
	CreatedAt    time.Time       `json:"created_at"`
	VersionAt    time.Time       `json:"version_at"`
}

type DatasetVersion struct {
	Dataset Dataset       `json:"dataset"`
	At      time.Time     `json:"at"`
	Items   []DatasetItem `json:"items"`
}

type TraceSource struct {
	TraceID       string `json:"trace_id"`
	ObservationID string `json:"observation_id,omitempty"`
}

type DatasetItem struct {
	ID             string          `json:"id"`
	RevisionID     string          `json:"revision_id"`
	DatasetID      string          `json:"dataset_id"`
	TaskRef        string          `json:"task_ref"`
	Input          json.RawMessage `json:"input"`
	ExpectedOutput json.RawMessage `json:"expected_output"`
	Metadata       json.RawMessage `json:"metadata"`
	Source         *TraceSource    `json:"source,omitempty"`
	ValidFrom      time.Time       `json:"valid_from"`
	Task           Task            `json:"task"`
	Verifier       Verifier        `json:"verifier"`
}

type DatasetItemRevision struct {
	Input              json.RawMessage `json:"input"`
	ExpectedOutput     json.RawMessage `json:"expected_output"`
	Metadata           json.RawMessage `json:"metadata,omitempty"`
	TaskRef            string          `json:"task_ref"`
	PreviousRevisionID string          `json:"previous_revision_id,omitempty"`
	Source             *TraceSource    `json:"source,omitempty"`
}

type Task struct {
	Ref         string `json:"ref"`
	Image       string `json:"image"`
	Instruction string `json:"instruction"`
	VerifierRef string `json:"verifier_ref"`
	// Command optionally initializes the environment in the task image.
	Command      []string          `json:"command,omitempty"`
	InitialFiles map[string]string `json:"initial_files,omitempty"`
}

type Verifier struct {
	Ref       string   `json:"ref"`
	Image     string   `json:"image,omitempty"`
	Command   []string `json:"command,omitempty"`
	Private   bool     `json:"private"`
	Metrics   []Metric `json:"metrics"`
	Artifacts []string `json:"artifacts,omitempty"`
}

type Metric struct {
	Name     string   `json:"name"`
	Min      *float64 `json:"min,omitempty"`
	Max      *float64 `json:"max,omitempty"`
	Required bool     `json:"required"`
}

type AgentExecution struct {
	AgentID     string   `json:"agent_id"`
	Ref         string   `json:"ref"`
	Version     string   `json:"version"`
	Image       string   `json:"image"`
	SnapshotRef string   `json:"snapshot_ref,omitempty"`
	Command     []string `json:"command,omitempty"`
}

// Page requests a stable, lexicographically ordered page after the given identifier.
type Page struct {
	After string
	Limit int
}

func (p Page) limit() (int, error) {
	if p.Limit < 0 || p.Limit > 500 {
		return 0, invalid("limit must be between 1 and 500")
	}
	if p.Limit == 0 {
		return 100, nil
	}
	return p.Limit, nil
}

func validName(name string) bool {
	return strings.TrimSpace(name) != "" && len(name) <= 200 && !strings.ContainsRune(name, '\x00')
}

func invalid(message string) error {
	return fmt.Errorf("%w: %s", domainerr.ErrInvalid, message)
}

func notFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return domainerr.ErrNotFound
	}
	return err
}

func foreignKeyMissing(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23503"
}
