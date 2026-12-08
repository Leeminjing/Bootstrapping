package evaluation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"bootstrapping/internal/catalog"
	"bootstrapping/internal/domainerr"
	"github.com/jackc/pgx/v5"
)

type PlanInput struct {
	DatasetID      string          `json:"dataset_id"`
	At             *time.Time      `json:"at,omitempty"`
	ItemIDs        []string        `json:"item_ids,omitempty"`
	Model          string          `json:"model"`
	ModelOptions   json.RawMessage `json:"model_options,omitempty"`
	Samples        int             `json:"samples"`
	Concurrency    int             `json:"concurrency"`
	MaxRetries     int             `json:"max_retries"`
	TimeoutSeconds int             `json:"timeout_seconds"`
}

type FrozenItem = catalog.DatasetItem

type FrozenPlan struct {
	PlanInput
	Fingerprint string       `json:"fingerprint"`
	Items       []FrozenItem `json:"items"`
}

type Catalog interface {
	ReadDatasetVersion(context.Context, string, string, time.Time, []string) (catalog.DatasetVersion, error)
	ResolveAgentExecutionTx(context.Context, pgx.Tx, string, string) (catalog.AgentExecution, error)
}

func invalid(message string) error {
	return fmt.Errorf("%w: %s", domainerr.ErrInvalid, message)
}

func canonicalObject(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value map[string]any
	if !json.Valid(raw) || decoder.Decode(&value) != nil || value == nil {
		return nil, invalid("model_options must be a JSON object")
	}
	if len(value) == 0 {
		return nil, nil
	}
	return json.Marshal(value)
}

func normalizePlanInput(in PlanInput) (PlanInput, error) {
	if strings.TrimSpace(in.DatasetID) == "" || strings.TrimSpace(in.Model) == "" {
		return PlanInput{}, invalid("dataset_id and model are required")
	}
	if in.Samples < 1 || in.Samples > math.MaxInt32 || in.Concurrency < 1 || in.MaxRetries < 0 ||
		in.MaxRetries >= math.MaxInt32 || in.TimeoutSeconds < 1 || int64(in.TimeoutSeconds) > int64(math.MaxInt64/time.Second)-300 {
		return PlanInput{}, invalid("samples, concurrency and timeout must be positive, and max_retries must be nonnegative")
	}
	in.ItemIDs = append([]string(nil), in.ItemIDs...)
	sort.Strings(in.ItemIDs)
	for i, id := range in.ItemIDs {
		if id == "" || (i > 0 && id == in.ItemIDs[i-1]) {
			return PlanInput{}, invalid("item_ids must contain unique nonempty IDs")
		}
	}
	if in.At != nil {
		at := in.At.UTC()
		in.At = &at
	}
	raw, err := canonicalObject(in.ModelOptions)
	in.ModelOptions = raw
	return in, err
}

func (s *Service) FreezeEvaluationPlan(ctx context.Context, project string, in PlanInput) (FrozenPlan, error) {
	normalized, err := normalizePlanInput(in)
	if err != nil {
		return FrozenPlan{}, err
	}
	var at time.Time
	if normalized.At != nil {
		at = *normalized.At
	}
	snapshot, err := s.catalog.ReadDatasetVersion(ctx, project, normalized.DatasetID, at, normalized.ItemIDs)
	if err != nil {
		return FrozenPlan{}, err
	}
	normalized.At = &snapshot.At
	items := append([]FrozenItem(nil), snapshot.Items...)
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	if len(items) == 0 || (len(normalized.ItemIDs) > 0 && len(items) != len(normalized.ItemIDs)) {
		return FrozenPlan{}, invalid("the selected dataset snapshot must contain all requested items")
	}
	if int64(len(items)) > math.MaxInt64/int64(normalized.Samples) {
		return FrozenPlan{}, invalid("evaluation plan exceeds the supported sample count")
	}
	normalized.ItemIDs = make([]string, len(items))
	for i, item := range items {
		if item.ID == "" || item.RevisionID == "" || item.Task.Ref == "" || item.Verifier.Ref == "" ||
			(i > 0 && item.ID == items[i-1].ID) {
			return FrozenPlan{}, invalid("dataset contains an item without a fixed task and verifier")
		}
		normalized.ItemIDs[i] = item.ID
	}
	plan := FrozenPlan{PlanInput: normalized, Items: items}
	plan.Fingerprint, err = planFingerprint(plan)
	return plan, err
}

func planFingerprint(plan FrozenPlan) (string, error) {
	// Identical immutable revisions are comparable even when read at different instants.
	plan.At = nil
	plan.Fingerprint = ""
	return digest(plan)
}

func digest(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	var decoded any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&decoded); err != nil {
		return "", err
	}
	raw, err = json.Marshal(decoded)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(raw)
	return hex.EncodeToString(hash[:]), nil
}
