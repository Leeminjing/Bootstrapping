package catalog

import (
	"context"
	"fmt"
	"io/fs"
	"math"
	"regexp"
	"slices"
	"strings"

	"bootstrapping/internal/domainerr"

	"github.com/jackc/pgx/v5"
)

var (
	referencePart = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	digestImage   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/-]*@sha256:[0-9a-f]{64}$`)
)

func validReference(ref string) bool {
	name, version, found := strings.Cut(ref, "@")
	return found && referencePart.MatchString(name) && referencePart.MatchString(version)
}

func (s *Service) validateExecution(projectID, image string, cmd []string) error {
	if len(image) > 512 || !digestImage.MatchString(image) {
		return invalid("image must be an OCI repository pinned by SHA-256 digest")
	}
	if len(cmd) > 0 && strings.TrimSpace(cmd[0]) == "" {
		return invalid("command must begin with an executable")
	}
	for _, arg := range cmd {
		if strings.ContainsRune(arg, '\x00') {
			return invalid("command argument contains NUL")
		}
	}
	if s.checkImage != nil {
		return s.checkImage(projectID, image)
	}
	return nil
}

func validRelativeFile(name string) bool {
	return fs.ValidPath(name) && name != "." && !strings.ContainsAny(name, "\\:\x00")
}

func (s *Service) PublishVerifier(ctx context.Context, projectID string, spec Verifier) (Verifier, error) {
	if !validReference(spec.Ref) {
		return Verifier{}, invalid("verifier ref must be an identifier@version")
	}
	if err := s.validateExecution(projectID, spec.Image, spec.Command); err != nil {
		return Verifier{}, err
	}
	if len(spec.Metrics) == 0 {
		return Verifier{}, invalid("at least one metric is required")
	}
	seen := make(map[string]bool, len(spec.Metrics))
	for _, metric := range spec.Metrics {
		if !referencePart.MatchString(metric.Name) || seen[metric.Name] {
			return Verifier{}, invalid("metrics must have unique names")
		}
		if !finite(metric.Min) || !finite(metric.Max) ||
			(metric.Min != nil && metric.Max != nil && *metric.Min > *metric.Max) {
			return Verifier{}, invalid("metric bounds must be finite and ordered")
		}
		seen[metric.Name] = true
	}
	paths := make(map[string]bool, len(spec.Artifacts))
	for _, path := range spec.Artifacts {
		if !validRelativeFile(path) || paths[path] {
			return Verifier{}, invalid("artifact paths must be unique relative files")
		}
		paths[path] = true
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			INSERT INTO verifier_versions (project_id, ref, specification)
			VALUES ($1, $2, $3) ON CONFLICT DO NOTHING
		`, projectID, spec.Ref, spec)
		if foreignKeyMissing(err) {
			return domainerr.ErrNotFound
		}
		if err != nil || tag.RowsAffected() > 0 {
			return err
		}
		var same bool
		err = tx.QueryRow(ctx, `
			SELECT specification = $3::jsonb
			FROM verifier_versions WHERE project_id = $1 AND ref = $2
		`, projectID, spec.Ref, spec).Scan(&same)
		return versionConflict(same, err)
	})
	return spec, err
}

func finite(bound *float64) bool {
	return bound == nil || (!math.IsNaN(*bound) && !math.IsInf(*bound, 0))
}

func versionConflict(same bool, err error) error {
	if err != nil {
		return err
	}
	if !same {
		return fmt.Errorf("%w: a published version cannot be changed", domainerr.ErrConflict)
	}
	return nil
}

func (s *Service) PublishTask(ctx context.Context, projectID string, spec Task) (Task, error) {
	if !validReference(spec.Ref) || !validReference(spec.VerifierRef) {
		return Task{}, invalid("task and verifier refs must be identifier@version")
	}
	if err := s.validateExecution(projectID, spec.Image, spec.Command); err != nil {
		return Task{}, err
	}
	for path := range spec.InitialFiles {
		if !validRelativeFile(path) {
			return Task{}, invalid("initial file paths must be relative files")
		}
		for parent := path; ; {
			index := strings.LastIndexByte(parent, '/')
			if index < 0 {
				break
			}
			parent = parent[:index]
			if _, file := spec.InitialFiles[parent]; file {
				return Task{}, invalid("an initial file path cannot use another file as a directory")
			}
		}
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			INSERT INTO task_versions (project_id, ref, verifier_ref, specification)
			VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING
		`, projectID, spec.Ref, spec.VerifierRef, spec)
		if foreignKeyMissing(err) {
			return domainerr.ErrNotFound
		}
		if err != nil || tag.RowsAffected() > 0 {
			return err
		}
		var same bool
		err = tx.QueryRow(ctx, `
			SELECT specification = $3::jsonb
			FROM task_versions WHERE project_id = $1 AND ref = $2
		`, projectID, spec.Ref, spec).Scan(&same)
		return versionConflict(same, err)
	})
	return spec, err
}

func (s *Service) ListTasks(ctx context.Context, projectID string, page Page) ([]Task, error) {
	return listSpecs[Task](ctx, s, page, projectID, `
		SELECT specification FROM task_versions
		WHERE project_id = $1 AND ref > $2 ORDER BY ref LIMIT $3
	`)
}

func (s *Service) ListVerifiers(ctx context.Context, projectID string, page Page) ([]Verifier, error) {
	return listSpecs[Verifier](ctx, s, page, projectID, `
		SELECT specification FROM verifier_versions
		WHERE project_id = $1 AND ref > $2 ORDER BY ref LIMIT $3
	`)
}

func listSpecs[T Task | Verifier](ctx context.Context, s *Service, page Page, projectID string, query string) ([]T, error) {
	limit, err := page.limit()
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, query, projectID, page.After, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	specs := []T{}
	for rows.Next() {
		var spec T
		if err := rows.Scan(&spec); err != nil {
			return nil, err
		}
		specs = append(specs, spec)
	}
	return specs, rows.Err()
}

func (s *Service) RegisterAgent(ctx context.Context, projectID string, item AgentExecution) (AgentExecution, error) {
	var registered AgentExecution
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		registered, err = s.RegisterAgentTx(ctx, tx, projectID, item)
		return err
	})
	return registered, err
}

// RegisterAgentTx lets Bootstrapping seal a version and register its execution in the same transaction.
func (s *Service) RegisterAgentTx(ctx context.Context, tx pgx.Tx, projectID string, item AgentExecution) (AgentExecution, error) {
	if !referencePart.MatchString(item.AgentID) || !referencePart.MatchString(item.Version) {
		return AgentExecution{}, invalid("agent_id and version must be valid identifiers")
	}
	ref := item.AgentID + "@" + item.Version
	if item.Ref != "" && item.Ref != ref {
		return AgentExecution{}, invalid("ref must match agent_id and version")
	}
	item.Ref = ref
	if err := s.validateExecution(projectID, item.Image, item.Command); err != nil {
		return AgentExecution{}, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO agents (project_id, id) VALUES ($1, $2) ON CONFLICT DO NOTHING
	`, projectID, item.AgentID); err != nil {
		if foreignKeyMissing(err) {
			return AgentExecution{}, domainerr.ErrNotFound
		}
		return AgentExecution{}, err
	}
	if item.Command == nil {
		item.Command = []string{}
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO agent_executions (project_id, agent_id, version, image, command, snapshot_ref)
		VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING
	`, projectID, item.AgentID, item.Version, item.Image, item.Command, item.SnapshotRef)
	if err != nil {
		return AgentExecution{}, err
	}
	if tag.RowsAffected() > 0 {
		return item, nil
	}
	existing, err := resolveAgent(ctx, tx, projectID, item.AgentID, item.Version)
	if err != nil {
		return AgentExecution{}, err
	}
	same := existing.Image == item.Image && existing.SnapshotRef == item.SnapshotRef &&
		slices.Equal(existing.Command, item.Command)
	return existing, versionConflict(same, nil)
}

func (s *Service) ResolveAgentExecution(ctx context.Context, projectID, ref string) (AgentExecution, error) {
	return resolveReference(ctx, s.pool, projectID, ref)
}

// ResolveAgentExecutionTx pins the fixed execution within a caller's submission transaction.
func (s *Service) ResolveAgentExecutionTx(ctx context.Context, tx pgx.Tx, projectID, ref string) (AgentExecution, error) {
	return resolveReference(ctx, tx, projectID, ref)
}

func resolveReference(ctx context.Context, db rowQuerier, projectID, ref string) (AgentExecution, error) {
	if !validReference(ref) {
		return AgentExecution{}, invalid("agent ref must be an identifier@version")
	}
	agentID, version, _ := strings.Cut(ref, "@")
	return resolveAgent(ctx, db, projectID, agentID, version)
}

func resolveAgent(ctx context.Context, db rowQuerier, projectID, agentID, version string) (AgentExecution, error) {
	item := AgentExecution{AgentID: agentID, Version: version, Ref: agentID + "@" + version}
	err := db.QueryRow(ctx, `
		SELECT image, command, snapshot_ref FROM agent_executions
		WHERE project_id = $1 AND agent_id = $2 AND version = $3
	`, projectID, agentID, version).Scan(&item.Image, &item.Command, &item.SnapshotRef)
	return item, notFound(err)
}

func (s *Service) ListAgents(ctx context.Context, projectID string, page Page) ([]AgentExecution, error) {
	limit, err := page.limit()
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT agent_id, version, agent_id || '@' || version AS ref, image, command, snapshot_ref
		FROM agent_executions WHERE project_id = $1 AND (agent_id || '@' || version) > $2
		ORDER BY ref LIMIT $3
	`, projectID, page.After, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	agents := []AgentExecution{}
	for rows.Next() {
		var item AgentExecution
		if err := rows.Scan(&item.AgentID, &item.Version, &item.Ref, &item.Image, &item.Command, &item.SnapshotRef); err != nil {
			return nil, err
		}
		agents = append(agents, item)
	}
	return agents, rows.Err()
}
