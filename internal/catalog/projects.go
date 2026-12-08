package catalog

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"

	"bootstrapping/internal/domainerr"

	"github.com/jackc/pgx/v5"
)

const (
	roleRead    = "read"
	roleOperate = "operate"
	roleManage  = "manage"
)

func roleRank(role string) int {
	switch role {
	case roleRead:
		return 1
	case roleOperate:
		return 2
	case roleManage:
		return 3
	default:
		return 0
	}
}

func validSubject(subject string) bool {
	return strings.TrimSpace(subject) != "" && len(subject) <= 512 && !strings.ContainsRune(subject, '\x00')
}

func (s *Service) CreateProject(ctx context.Context, subject, name string) (Project, error) {
	if !validSubject(subject) {
		return Project{}, domainerr.ErrForbidden
	}
	name = strings.TrimSpace(name)
	if !validName(name) {
		return Project{}, invalid("project name is required and may contain at most 200 bytes")
	}
	project := Project{ID: rand.Text(), Name: name, Role: roleManage}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `
			INSERT INTO projects (id, name) VALUES ($1, $2) RETURNING created_at
		`, project.ID, project.Name).Scan(&project.CreatedAt); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO project_members (project_id, subject, role) VALUES ($1, $2, $3)
		`, project.ID, subject, roleManage)
		return err
	})
	return project, err
}

func (s *Service) ListProjects(ctx context.Context, subject string) ([]Project, error) {
	if !validSubject(subject) {
		return nil, domainerr.ErrForbidden
	}
	rows, err := s.pool.Query(ctx, `
		SELECT p.id, p.name, m.role, p.created_at
		FROM project_members m JOIN projects p ON p.id = m.project_id
		WHERE m.subject = $1 ORDER BY p.id
	`, subject)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	projects := []Project{}
	for rows.Next() {
		var project Project
		if err := rows.Scan(&project.ID, &project.Name, &project.Role, &project.CreatedAt); err != nil {
			return nil, err
		}
		projects = append(projects, project)
	}
	return projects, rows.Err()
}

type rowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func requireAccess(ctx context.Context, db rowQuerier, subject, projectID, permission string) error {
	required := roleRank(permission)
	if required == 0 || projectID == "" || !validSubject(subject) {
		return domainerr.ErrForbidden
	}
	var role string
	err := db.QueryRow(ctx, `
		SELECT role FROM project_members WHERE project_id = $1 AND subject = $2
	`, projectID, subject).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) {
		return domainerr.ErrForbidden
	}
	if err != nil {
		return err
	}
	if roleRank(role) < required {
		return domainerr.ErrForbidden
	}
	return nil
}

func (s *Service) RequireProjectAccess(ctx context.Context, subject, projectID, permission string) error {
	return requireAccess(ctx, s.pool, subject, projectID, permission)
}

func (s *Service) SetProjectAccess(ctx context.Context, actor, projectID string, access ProjectAccess) error {
	if !validSubject(access.Subject) || (access.Role != "" && roleRank(access.Role) == 0) {
		return invalid("subject and a valid role or empty revocation role are required")
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := requireAccess(ctx, tx, actor, projectID, roleManage); err != nil {
			return err
		}
		// Serialize membership writes. Check again after locking so a revoked manager
		// cannot change permissions when a concurrent membership edit finishes.
		var locked string
		if err := tx.QueryRow(ctx, `
			SELECT id FROM projects WHERE id = $1 FOR UPDATE
		`, projectID).Scan(&locked); err != nil {
			return notFound(err)
		}
		if err := requireAccess(ctx, tx, actor, projectID, roleManage); err != nil {
			return err
		}
		if access.Role == "" {
			_, err := tx.Exec(ctx, `
				DELETE FROM project_members WHERE project_id = $1 AND subject = $2
			`, projectID, access.Subject)
			return err
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO project_members (project_id, subject, role) VALUES ($1, $2, $3)
			ON CONFLICT (project_id, subject) DO UPDATE SET role = EXCLUDED.role
		`, projectID, access.Subject, access.Role)
		return err
	})
}

func (s *Service) ListProjectAccess(ctx context.Context, actor, projectID string) ([]ProjectAccess, error) {
	if err := s.RequireProjectAccess(ctx, actor, projectID, roleManage); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT subject, role FROM project_members WHERE project_id = $1 ORDER BY subject
	`, projectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	access := []ProjectAccess{}
	for rows.Next() {
		var member ProjectAccess
		if err := rows.Scan(&member.Subject, &member.Role); err != nil {
			return nil, err
		}
		access = append(access, member)
	}
	return access, rows.Err()
}
