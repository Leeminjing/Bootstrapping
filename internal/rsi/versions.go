package rsi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"

	"bootstrapping/internal/catalog"
	"bootstrapping/internal/httpapi"

	"github.com/jackc/pgx/v5"
)

type ImportInput struct {
	Image          string            `json:"image"`
	Command        []string          `json:"command"`
	Files          map[string][]byte `json:"files"`
	IdempotencyKey string            `json:"idempotency_key"`
}

type RollbackInput struct {
	ExpectedVersion string `json:"expected_version_id"`
	TargetVersion   string `json:"target_version_id"`
	Reason          string `json:"reason"`
	IdempotencyKey  string `json:"idempotency_key"`
}

type versionPage struct {
	Page[Version]
	CurrentVersionID string `json:"current_version_id"`
}

func (s *Service) ImportInitialVersion(ctx context.Context, project, agent string, in ImportInput) (Version, error) {
	if in.IdempotencyKey == "" || len(in.Files) == 0 {
		return Version{}, invalid("an idempotency key and initial harness files are required")
	}
	digest, err := s.storeBundle(ctx, project, in.Files)
	if err != nil {
		return Version{}, err
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return Version{}, err
	}
	defer tx.Rollback(context.Background())
	if err := lockAgent(ctx, tx, project, agent); err != nil {
		return Version{}, err
	}
	key := "initial:" + in.IdempotencyKey
	version, err := scanVersion(tx.QueryRow(ctx, "SELECT "+versionColumns+" FROM rsi_agent_versions WHERE project_id=$1 AND agent_id=$2 AND request_key=$3", project, agent, key))
	switch {
	case err == nil:
		if version.Digest != digest || version.Image != in.Image || !slices.Equal(version.Command, in.Command) {
			return Version{}, conflict("idempotency key is already used for a different initial bundle")
		}
		return version, nil
	case !errors.Is(err, httpapi.ErrNotFound):
		return Version{}, err
	}
	var current string
	if err := tx.QueryRow(ctx, "SELECT version_id FROM rsi_agent_references WHERE project_id=$1 AND agent_id=$2", project, agent).Scan(&current); !errors.Is(err, pgx.ErrNoRows) {
		if err == nil {
			return Version{}, conflict("agent already has an initial reference")
		}
		return Version{}, err
	}
	version, err = s.SealAgentVersion(ctx, tx, project, agent, nil, key, digest, in.Image, in.Command)
	if err != nil {
		return Version{}, err
	}
	if _, err := tx.Exec(ctx, "INSERT INTO rsi_agent_references(project_id,agent_id,version_id) VALUES($1,$2,$3)", project, agent, version.ID); err != nil {
		return Version{}, err
	}
	return version, tx.Commit(ctx)
}

func (s *Service) SealAgentVersion(ctx context.Context, tx pgx.Tx, project, agent string, parent *string, key, digest, image string, command []string) (Version, error) {
	if command == nil {
		command = []string{}
	}
	id := stableID("version", project, agent, key)
	_, err := s.agents.RegisterAgentTx(ctx, tx, project, catalog.AgentExecution{AgentID: agent, Version: id, Image: image, Command: command, SnapshotRef: digest})
	if err != nil {
		return Version{}, err
	}
	return scanVersion(tx.QueryRow(ctx, `
		INSERT INTO rsi_agent_versions(project_id,agent_id,version_id,parent_version_id,digest,image,command,request_key)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8)
		RETURNING `+versionColumns, project, agent, id, parent, digest, image, command, key))
}

func (s *Service) ResolveAgentVersion(ctx context.Context, project, agent, version string) (Version, map[string][]byte, error) {
	found, err := scanVersion(s.db.QueryRow(ctx, "SELECT "+versionColumns+" FROM rsi_agent_versions WHERE project_id=$1 AND agent_id=$2 AND version_id=$3", project, agent, version))
	if err != nil {
		return Version{}, nil, err
	}
	raw, err := s.blobs.Get(ctx, project, found.Digest)
	if err != nil {
		return Version{}, nil, err
	}
	sum := sha256.Sum256(raw)
	if "sha256:"+hex.EncodeToString(sum[:]) != found.Digest {
		return Version{}, nil, errors.New("sealed harness digest mismatch")
	}
	var files map[string][]byte
	err = json.Unmarshal(raw, &files)
	return found, files, err
}

func (s *Service) ListAgentVersions(ctx context.Context, project, agent, cursor string, limit int) (versionPage, error) {
	result := versionPage{Page: Page[Version]{Items: []Version{}}}
	if err := s.db.QueryRow(ctx, "SELECT version_id FROM rsi_agent_references WHERE project_id=$1 AND agent_id=$2", project, agent).Scan(&result.CurrentVersionID); err != nil {
		return result, rowError(err)
	}
	rows, err := s.db.Query(ctx, "SELECT "+versionColumns+` FROM rsi_agent_versions
		WHERE project_id=$1 AND agent_id=$2 AND version_id>$3 ORDER BY version_id LIMIT $4`, project, agent, cursor, limit+1)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		version, err := scanVersion(rows)
		if err != nil {
			return result, err
		}
		result.Items = append(result.Items, version)
	}
	if len(result.Items) > limit {
		result.Items = result.Items[:limit]
		result.NextCursor = result.Items[limit-1].ID
	}
	return result, rows.Err()
}

func (s *Service) ListVersionDecisions(ctx context.Context, project, agent, cursor string, limit int) (Page[VersionDecision], error) {
	result := Page[VersionDecision]{Items: []VersionDecision{}}
	rows, err := s.db.Query(ctx, "SELECT "+decisionColumns+` FROM rsi_version_decisions
		WHERE project_id=$1 AND agent_id=$2 AND decision_id>$3 ORDER BY decision_id LIMIT $4`, project, agent, cursor, limit+1)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		decision, err := scanDecision(rows)
		if err != nil {
			return result, err
		}
		result.Items = append(result.Items, decision)
	}
	if len(result.Items) > limit {
		result.Items = result.Items[:limit]
		result.NextCursor = result.Items[limit-1].ID
	}
	return result, rows.Err()
}

type decisionInput struct {
	Expected      string
	Target        string
	Reason        string
	Action        string
	RequestKey    string
	Request       any
	ExperimentIDs []string
	RunID         *string
}

func (s *Service) CommitVersionDecision(ctx context.Context, project, agent string, in decisionInput) (VersionDecision, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return VersionDecision{}, err
	}
	defer tx.Rollback(context.Background())
	if err := lockAgent(ctx, tx, project, agent); err != nil {
		return VersionDecision{}, err
	}
	decision, err := scanDecision(tx.QueryRow(ctx, "SELECT "+decisionColumns+" FROM rsi_version_decisions WHERE project_id=$1 AND agent_id=$2 AND request_key=$3", project, agent, in.RequestKey))
	if err == nil {
		var matches bool
		err = tx.QueryRow(ctx, "SELECT request=$3::jsonb FROM rsi_version_decisions WHERE project_id=$1 AND decision_id=$2", project, decision.ID, in.Request).Scan(&matches)
		if err == nil && !matches {
			err = conflict("idempotency key is already used for a different version decision")
		}
		return decision, err
	}
	if !errors.Is(err, httpapi.ErrNotFound) {
		return VersionDecision{}, err
	}
	var state string
	if in.RunID != nil {
		err := tx.QueryRow(ctx, "SELECT state FROM rsi_runs WHERE project_id=$1 AND run_id=$2 AND agent_id=$3 FOR UPDATE", project, *in.RunID, agent).Scan(&state)
		if err != nil {
			return VersionDecision{}, rowError(err)
		}
		if state == "cancelling" && in.Action != "cancel" {
			return VersionDecision{}, errCancelled
		}
		if in.Action == "cancel" && state != "cancelling" {
			return VersionDecision{}, conflict("optimization is not cancelling")
		}
	}
	var current string
	err = tx.QueryRow(ctx, "SELECT version_id FROM rsi_agent_references WHERE project_id=$1 AND agent_id=$2 FOR UPDATE", project, agent).Scan(&current)
	if err != nil {
		return VersionDecision{}, rowError(err)
	}
	action, target, reason := in.Action, in.Target, in.Reason
	if action == "cancel" {
		action = "retain"
	}
	if current != in.Expected {
		if action == "rollback" {
			return VersionDecision{}, conflict("reference version changed")
		}
		if action == "adopt" {
			action, reason = "retain", "reference version changed during optimization"
		}
	}
	if action == "retain" {
		target = current
	} else {
		var exists bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM rsi_agent_versions WHERE project_id=$1 AND agent_id=$2 AND version_id=$3)", project, agent, target).Scan(&exists); err != nil {
			return VersionDecision{}, err
		}
		if !exists {
			return VersionDecision{}, httpapi.ErrNotFound
		}
		if _, err := tx.Exec(ctx, "UPDATE rsi_agent_references SET version_id=$3 WHERE project_id=$1 AND agent_id=$2", project, agent, target); err != nil {
			return VersionDecision{}, err
		}
	}
	if in.ExperimentIDs == nil {
		in.ExperimentIDs = []string{}
	}
	id := stableID("decision", project, agent, in.RequestKey)
	decision, err = scanDecision(tx.QueryRow(ctx, `
		INSERT INTO rsi_version_decisions(project_id,agent_id,decision_id,run_id,action,before_version_id,after_version_id,reason,request_key,request,experiment_ids)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING `+decisionColumns, project, agent, id, in.RunID, action, current, target, reason, in.RequestKey, in.Request, in.ExperimentIDs))
	if err != nil {
		return VersionDecision{}, err
	}
	if in.RunID != nil {
		nextState := "completed"
		if state == "cancelling" {
			nextState = "cancelled"
		}
		if _, err := tx.Exec(ctx, "UPDATE rsi_runs SET state=$3, updated_at=clock_timestamp() WHERE project_id=$1 AND run_id=$2", project, *in.RunID, nextState); err != nil {
			return VersionDecision{}, err
		}
	}
	return decision, tx.Commit(ctx)
}

func (s *Service) RollbackAgentVersion(ctx context.Context, project, agent string, in RollbackInput) (VersionDecision, error) {
	if in.ExpectedVersion == "" || in.TargetVersion == "" || in.TargetVersion == in.ExpectedVersion || strings.TrimSpace(in.Reason) == "" || in.IdempotencyKey == "" {
		return VersionDecision{}, invalid("expected reference, a different historical version, a reason and an idempotency key are required")
	}
	return s.CommitVersionDecision(ctx, project, agent, decisionInput{
		Expected: in.ExpectedVersion, Target: in.TargetVersion, Reason: in.Reason, Action: "rollback",
		RequestKey: "rollback:" + in.IdempotencyKey, Request: in,
	})
}

func (s *Service) storeBundle(ctx context.Context, project string, files map[string][]byte) (string, error) {
	for name := range files {
		if !validPath(name) {
			return "", invalid("invalid harness file path: " + name)
		}
		for directory := path.Dir(name); directory != "."; directory = path.Dir(directory) {
			if _, conflict := files[directory]; conflict {
				return "", invalid("a harness path is both a file and directory: " + directory)
			}
		}
	}
	encoded, err := json.Marshal(files)
	if err != nil {
		return "", err
	}
	return s.blobs.Put(ctx, project, encoded)
}

func validPath(name string) bool {
	return name != "" && name != "." && !path.IsAbs(name) &&
		path.Clean(name) == name && name != ".." && !strings.HasPrefix(name, "../") &&
		!strings.ContainsAny(name, "\\:\x00")
}

func validateScope(before, after map[string][]byte, allowed []string) error {
	for name := range after {
		prior, exists := before[name]
		if (!exists || !bytes.Equal(prior, after[name])) && !inScope(name, allowed) {
			return fmt.Errorf("harness changed outside the permitted scope: %s", name)
		}
	}
	for name := range before {
		if _, exists := after[name]; !exists && !inScope(name, allowed) {
			return fmt.Errorf("harness deleted outside the permitted scope: %s", name)
		}
	}
	return nil
}

func inScope(name string, allowed []string) bool {
	if !validPath(name) {
		return false
	}
	for _, directory := range allowed {
		if name == directory || strings.HasPrefix(name, directory+"/") {
			return true
		}
	}
	return false
}

func lockAgent(ctx context.Context, tx pgx.Tx, project, agent string) error {
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", stableID("rsi-agent", project, agent))
	return err
}

const versionColumns = "version_id,agent_id,parent_version_id,digest,image,command,created_at"
const decisionColumns = "decision_id,run_id,action,before_version_id,after_version_id,reason,experiment_ids,created_at"

func scanVersion(row rowScanner) (Version, error) {
	var v Version
	err := row.Scan(&v.ID, &v.AgentID, &v.Parent, &v.Digest, &v.Image, &v.Command, &v.Created)
	v.AgentRef = agentRef(v.AgentID, v.ID)
	return v, rowError(err)
}

func scanDecision(row rowScanner) (VersionDecision, error) {
	var d VersionDecision
	err := row.Scan(&d.ID, &d.RunID, &d.Action, &d.BeforeVersionID, &d.AfterVersionID, &d.Reason, &d.ExperimentIDs, &d.CreatedAt)
	return d, rowError(err)
}
