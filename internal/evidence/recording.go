package evidence

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"mime"
	"sort"
	"strings"
	"time"

	"bootstrapping/internal/domainerr"
	"github.com/jackc/pgx/v5"
)

func (s *Service) CreateExperimentTrace(ctx context.Context, tx pgx.Tx, project, experiment, item, revision string) (string, error) {
	id := recordID("experiment-trace", experiment, item)
	var created time.Time
	err := tx.QueryRow(ctx, `INSERT INTO evidence_traces(project_id, trace_id, experiment_id, item_id, revision_id, name)
		VALUES ($1, $2, $3, $4, $5, 'Experiment item') RETURNING created_at`,
		project, id, experiment, item, revision).Scan(&created)
	if err != nil {
		return "", fmt.Errorf("create experiment trace: %w", err)
	}
	_, err = writeObservation(ctx, tx, project, id, "", Observation{
		ID: experimentRoot(id), Kind: "experiment_item", Name: "Experiment item accepted", StartTime: created,
	})
	if err != nil {
		return "", fmt.Errorf("create experiment root observation: %w", err)
	}
	return id, nil
}

func (s *Service) ValidateSource(ctx context.Context, project, trace, observation string) error {
	var exists bool
	err := s.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM evidence_traces t
		WHERE t.project_id=$1 AND t.trace_id=$2 AND t.experiment_id IS NULL AND
		  ($3='' OR EXISTS (SELECT 1 FROM evidence_observations o
		    WHERE o.project_id=t.project_id AND o.trace_id=t.trace_id AND o.observation_id=$3)))`,
		project, trace, observation).Scan(&exists)
	if err == nil && !exists {
		return fmt.Errorf("%w: source trace or observation", domainerr.ErrNotFound)
	}
	return err
}

// IngestTrace appends observations to a production trace. A replay must carry
// the same metadata and values for every identity that already exists.
func (s *Service) IngestTrace(ctx context.Context, project string, trace Trace) error {
	if trace.ID == "" || trace.Name == "" || len(trace.Observations) == 0 || trace.ExperimentID != "" ||
		trace.ItemID != "" || trace.RevisionID != "" || !validJSON(trace.Data) {
		return fmt.Errorf("%w: a production trace requires an ID, name and observations", domainerr.ErrInvalid)
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))

	_, err = tx.Exec(ctx, `INSERT INTO evidence_traces(project_id, trace_id, name, data)
		VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, project, trace.ID, trace.Name, jsonPayload(trace.Data))
	if err != nil {
		return err
	}
	var matches bool
	var created time.Time
	err = tx.QueryRow(ctx, `SELECT experiment_id IS NULL AND name=$3 AND data=$4::jsonb, created_at
		FROM evidence_traces WHERE project_id=$1 AND trace_id=$2 FOR UPDATE`,
		project, trace.ID, trace.Name, jsonPayload(trace.Data)).Scan(&matches, &created)
	if err != nil {
		return err
	}
	if !matches {
		return fmt.Errorf("%w: trace ID already has different metadata", domainerr.ErrConflict)
	}
	rows, err := tx.Query(ctx, `SELECT observation_id FROM evidence_observations WHERE project_id=$1 AND trace_id=$2`,
		project, trace.ID)
	if err != nil {
		return err
	}
	known := make(map[string]bool)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		known[id] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	sorted, err := orderedObservations(trace.Observations, known, "", created)
	if err != nil {
		return err
	}
	var added []string
	for _, observation := range sorted {
		newRecord, err := writeObservation(ctx, tx, project, trace.ID, "", observation)
		if err != nil {
			return err
		}
		if newRecord {
			added = append(added, observation.ID)
		}
	}
	if len(added) != 0 {
		err = enqueue(ctx, tx, project, trace.ID, "production_trace", recordID(trace.ID, added...))
		if err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (s *Service) PrepareTrial(ctx context.Context, trial TrialResult) (TrialResult, error) {
	if trial.ProjectID == "" || trial.ExperimentID == "" || trial.ItemID == "" || trial.TraceID == "" ||
		trial.TrialID == "" || trial.Sample < 0 || !validJSON(trial.Output) {
		return TrialResult{}, fmt.Errorf("%w: incomplete trial result", domainerr.ErrInvalid)
	}
	switch trial.Status {
	case "scored":
		if len(trial.Scores) == 0 {
			return TrialResult{}, fmt.Errorf("%w: scored attempts require a score", domainerr.ErrInvalid)
		}
	case "failed", "cancelled":
		if len(trial.Scores) != 0 {
			return TrialResult{}, fmt.Errorf("%w: unsuccessful attempts cannot submit official scores", domainerr.ErrInvalid)
		}
	default:
		return TrialResult{}, fmt.Errorf("%w: invalid terminal trial status", domainerr.ErrInvalid)
	}
	if trial.FinishedAt != nil && !trial.StartedAt.IsZero() && trial.FinishedAt.Before(trial.StartedAt) {
		return TrialResult{}, fmt.Errorf("%w: trial finished before it started", domainerr.ErrInvalid)
	}
	metrics := make(map[string]bool, len(trial.Scores))
	trial.Scores = append([]Score(nil), trial.Scores...)
	for index, score := range trial.Scores {
		if score.Metric == "" || score.VerifierRef == "" || metrics[score.Metric] || !finite(score.Value) {
			return TrialResult{}, fmt.Errorf("%w: invalid or duplicate score", domainerr.ErrInvalid)
		}
		metrics[score.Metric] = true
		trial.Scores[index].ID = recordID("trial-score", trial.TrialID, score.Metric)
	}
	sort.Slice(trial.Scores, func(i, j int) bool { return trial.Scores[i].Metric < trial.Scores[j].Metric })
	var err error
	trial.Observations, err = orderedObservations(trial.Observations, map[string]bool{trial.TrialID: true}, trial.TrialID, time.Time{})
	if err != nil {
		return TrialResult{}, err
	}
	keys := make(map[string]bool, len(trial.Artifacts))
	trial.Artifacts = append([]Artifact(nil), trial.Artifacts...)
	for i := range trial.Artifacts {
		artifact := &trial.Artifacts[i]
		if !fs.ValidPath(artifact.Key) || artifact.Key == "." || keys[artifact.Key] || strings.Contains(artifact.Key, `\`) {
			return TrialResult{}, fmt.Errorf("%w: invalid or duplicate artifact key", domainerr.ErrInvalid)
		}
		keys[artifact.Key] = true
		if artifact.ContentType == "" {
			artifact.ContentType = "application/octet-stream"
		}
		if _, _, err := mime.ParseMediaType(artifact.ContentType); err != nil {
			return TrialResult{}, fmt.Errorf("%w: malformed artifact content type", domainerr.ErrInvalid)
		}
	}
	sort.Slice(trial.Artifacts, func(i, j int) bool { return trial.Artifacts[i].Key < trial.Artifacts[j].Key })
	for i := range trial.Artifacts {
		artifact := &trial.Artifacts[i]
		digest, err := s.blobs.Put(ctx, trial.ProjectID, artifact.Data)
		if err != nil {
			return TrialResult{}, fmt.Errorf("archive artifact %q: %w", artifact.Key, err)
		}
		artifact.SHA256, artifact.Size, artifact.Data = digest, int64(len(artifact.Data)), nil
	}
	payload, err := json.Marshal(trial)
	if err != nil {
		return TrialResult{}, err
	}
	trial.Recording, err = s.blobs.Put(ctx, trial.ProjectID, payload)
	if err != nil {
		return TrialResult{}, fmt.Errorf("archive trial recording: %w", err)
	}
	return trial, nil
}

// ArchiveTrialResult is called in the transaction that conditionally marks
// this execution current and terminal. Preparation performs all object writes
// before opening that transaction.
func (s *Service) ArchiveTrialResult(ctx context.Context, tx pgx.Tx, trial TrialResult) error {
	if _, err := blobKey(trial.ProjectID, trial.Recording); err != nil {
		return fmt.Errorf("%w: trial evidence must be prepared before committing", domainerr.ErrInvalid)
	}
	var created time.Time
	err := tx.QueryRow(ctx, `SELECT created_at FROM evidence_traces
		WHERE project_id=$1 AND trace_id=$2 AND experiment_id=$3 AND item_id=$4`,
		trial.ProjectID, trial.TraceID, trial.ExperimentID, trial.ItemID).Scan(&created)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: trial is not associated with the specified experiment item", domainerr.ErrNotFound)
	}
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO evidence_trials(project_id, trial_id, trace_id, sample_no, retry_of, status,
		output, failure, recording_digest) VALUES ($1,$2,$3,$4,nullif($5,''),$6,$7,$8,$9) ON CONFLICT DO NOTHING`,
		trial.ProjectID, trial.TrialID, trial.TraceID, trial.Sample, trial.RetryOf, trial.Status, jsonPayload(trial.Output),
		trial.Error, trial.Recording)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		var recording string
		err = tx.QueryRow(ctx, `SELECT recording_digest FROM evidence_trials WHERE project_id=$1 AND trial_id=$2`,
			trial.ProjectID, trial.TrialID).Scan(&recording)
		if err == nil && recording != trial.Recording {
			return fmt.Errorf("%w: trial has already been archived", domainerr.ErrConflict)
		}
		return err
	}
	root := normalizeTimes(Observation{
		ID: trial.TrialID, ParentID: experimentRoot(trial.TraceID), Kind: "trial", Name: trial.Status,
		StartTime: trial.StartedAt, EndTime: trial.FinishedAt,
	}, created)
	_, err = writeObservation(ctx, tx, trial.ProjectID, trial.TraceID, trial.TrialID, root)
	if err != nil {
		return err
	}
	for _, observation := range trial.Observations {
		observation = normalizeTimes(observation, root.StartTime)
		if _, err := writeObservation(ctx, tx, trial.ProjectID, trial.TraceID, trial.TrialID, observation); err != nil {
			return err
		}
	}
	for _, score := range trial.Scores {
		_, err := tx.Exec(ctx, `INSERT INTO evidence_trial_scores(project_id, trial_id, score_id, metric, value, verifier_ref)
			VALUES ($1,$2,$3,$4,$5,$6)`, trial.ProjectID, trial.TrialID, score.ID, score.Metric, score.Value, score.VerifierRef)
		if err != nil {
			return err
		}
	}
	for _, artifact := range trial.Artifacts {
		_, err := tx.Exec(ctx, `INSERT INTO evidence_artifacts(project_id, trial_id, artifact_key, content_type, digest, size_bytes)
			VALUES ($1,$2,$3,$4,$5,$6)`, trial.ProjectID, trial.TrialID, artifact.Key, artifact.ContentType, artifact.SHA256, artifact.Size)
		if err != nil {
			return err
		}
	}
	return enqueue(ctx, tx, trial.ProjectID, trial.ExperimentID, "trial", trial.TrialID)
}

func (s *Service) ReadArtifact(ctx context.Context, project, trial, key string) (Artifact, error) {
	var artifact Artifact
	err := s.db.QueryRow(ctx, `SELECT artifact_key, content_type, digest, size_bytes FROM evidence_artifacts
		WHERE project_id=$1 AND trial_id=$2 AND artifact_key=$3`, project, trial, key).
		Scan(&artifact.Key, &artifact.ContentType, &artifact.SHA256, &artifact.Size)
	if errors.Is(err, pgx.ErrNoRows) {
		return Artifact{}, fmt.Errorf("%w: artifact", domainerr.ErrNotFound)
	}
	if err != nil {
		return Artifact{}, err
	}
	artifact.Data, err = s.blobs.Get(ctx, project, artifact.SHA256)
	if err == nil && (int64(len(artifact.Data)) != artifact.Size || contentDigest(artifact.Data) != artifact.SHA256) {
		err = errors.New("archived artifact differs from its reference")
	}
	return artifact, err
}

func writeObservation(ctx context.Context, tx pgx.Tx, project, trace, trial string, o Observation) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO evidence_observations(project_id, trace_id, trial_id, observation_id,
		parent_observation_id, kind, name, start_time, end_time, data) VALUES ($1,$2,nullif($3,''),$4,nullif($5,''),$6,$7,$8,$9,$10)
		ON CONFLICT DO NOTHING`, project, trace, trial, o.ID, o.ParentID, o.Kind, o.Name, o.StartTime, o.EndTime, jsonPayload(o.Data))
	if err != nil || tag.RowsAffected() != 0 {
		return tag.RowsAffected() != 0, err
	}
	var matches bool
	err = tx.QueryRow(ctx, `SELECT trial_id IS NOT DISTINCT FROM nullif($3,'') AND parent_observation_id IS NOT DISTINCT FROM nullif($5,'')
		AND kind=$6 AND name=$7 AND start_time=$8 AND end_time IS NOT DISTINCT FROM $9 AND data=$10::jsonb
		FROM evidence_observations WHERE project_id=$1 AND trace_id=$2 AND observation_id=$4`,
		project, trace, trial, o.ID, o.ParentID, o.Kind, o.Name, o.StartTime, o.EndTime, jsonPayload(o.Data)).Scan(&matches)
	if err == nil && !matches {
		err = fmt.Errorf("%w: observation ID already has different content", domainerr.ErrConflict)
	}
	return false, err
}

func orderedObservations(input []Observation, known map[string]bool, root string, defaultTime time.Time) ([]Observation, error) {
	children := make(map[string][]Observation)
	all := make(map[string]bool, len(input))
	for _, observation := range input {
		if observation.ID == "" || observation.Name == "" || observation.Kind == "" || all[observation.ID] ||
			(root != "" && observation.ID == root) || !validJSON(observation.Data) {
			return nil, fmt.Errorf("%w: invalid or duplicate observation", domainerr.ErrInvalid)
		}
		all[observation.ID] = true
		if observation.ParentID == "" {
			observation.ParentID = root
		}
		observation = normalizeTimes(observation, defaultTime)
		if observation.EndTime != nil && !observation.StartTime.IsZero() && observation.EndTime.Before(observation.StartTime) {
			return nil, fmt.Errorf("%w: the observation ends before it starts", domainerr.ErrInvalid)
		}
		children[observation.ParentID] = append(children[observation.ParentID], observation)
	}
	output := make([]Observation, 0, len(input))
	for _, observation := range input {
		parent := observation.ParentID
		if parent == "" {
			parent = root
		}
		if (parent == "" || known[parent]) && !all[parent] && len(children[parent]) != 0 {
			output = append(output, children[parent]...)
			delete(children, parent)
		}
	}
	for i := 0; i < len(output); i++ {
		output = append(output, children[output[i].ID]...)
	}
	if len(output) != len(input) {
		return nil, fmt.Errorf("%w: observations contain an unknown parent or cycle", domainerr.ErrInvalid)
	}
	return output, nil
}

func normalizeTimes(o Observation, defaultTime time.Time) Observation {
	if o.StartTime.IsZero() {
		if o.EndTime != nil {
			o.StartTime = *o.EndTime
		} else {
			o.StartTime = defaultTime
		}
	}
	o.StartTime = o.StartTime.UTC().Truncate(time.Microsecond)
	if o.EndTime != nil {
		end := o.EndTime.UTC().Truncate(time.Microsecond)
		o.EndTime = &end
	}
	return o
}

func experimentRoot(trace string) string {
	return recordID("experiment-root", trace)
}

func recordID(namespace string, fields ...string) string {
	payload, _ := json.Marshal(append([]string{namespace}, fields...))
	return strings.TrimPrefix(contentDigest(payload), "sha256:")
}

func validJSON(value json.RawMessage) bool {
	return len(value) == 0 || json.Valid(value)
}

func jsonPayload(value json.RawMessage) json.RawMessage {
	if len(value) == 0 {
		return json.RawMessage("null")
	}
	return value
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}
