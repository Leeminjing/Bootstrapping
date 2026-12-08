package evidence

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/jackc/pgx/v5"
)

//go:embed clickhouse.sql
var analyticsSchema string

//go:embed projection.sql
var projectionQuery string

type Analytics struct {
	conn driver.Conn
}

func OpenClickHouse(_ context.Context, dsn string) (*Analytics, error) {
	options, err := clickhouse.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse ClickHouse DSN: %w", err)
	}
	conn, err := clickhouse.Open(options)
	if err != nil {
		return nil, fmt.Errorf("open ClickHouse connection: %w", err)
	}
	return &Analytics{conn: conn}, nil
}

func (a *Analytics) Close() error {
	return a.conn.Close()
}

type outboxEvent struct {
	ID       int64
	Project  string
	Scope    string
	Kind     string
	Dedupe   string
	Failures int
}

type projectedRecord struct {
	Kind    string
	ID      string
	Parent  string
	Payload string
}

func (s *Service) RunProjector(ctx context.Context) error {
	if s.analytics == nil {
		return errors.New("ClickHouse analytics is required for the projector")
	}
	var initialized bool
	for ctx.Err() == nil {
		var processed bool
		var err error
		if !initialized {
			err = s.initProjection(ctx)
			initialized = err == nil
		}
		if err == nil {
			processed, err = s.projectNext(ctx)
		}
		if err != nil && ctx.Err() == nil {
			slog.ErrorContext(ctx, "evidence projector iteration", "error", err)
		}
		if !processed || err != nil {
			timer := time.NewTimer(time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	}
	return ctx.Err()
}

// Keep the durable events available for rebuilding an empty analytics store.
func (s *Service) initProjection(ctx context.Context) error {
	timeout, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	tx, err := s.db.Begin(timeout)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.WithoutCancel(timeout))
	// Serialize the empty-store check among projector replicas.
	if _, err := tx.Exec(timeout, "SELECT pg_advisory_xact_lock(1737945816)"); err != nil {
		return err
	}
	if err := s.analytics.conn.Exec(timeout, analyticsSchema); err != nil {
		return err
	}
	var count uint64
	if err := s.analytics.conn.QueryRow(timeout, "SELECT count() FROM (SELECT 1 FROM touchstone_evidence LIMIT 1)").Scan(&count); err != nil {
		return err
	}
	if count == 0 {
		if _, err := tx.Exec(timeout, `UPDATE evidence_outbox SET delivered_at=NULL, ready_at=now(), failures=0
			WHERE delivered_at IS NOT NULL`); err != nil {
			return err
		}
		if _, err := tx.Exec(timeout, "UPDATE evidence_experiment_analyses SET projected_at=NULL WHERE projected_at IS NOT NULL"); err != nil {
			return err
		}
	}
	return tx.Commit(timeout)
}

func (s *Service) projectNext(ctx context.Context) (bool, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	var event outboxEvent
	err = tx.QueryRow(ctx, `SELECT event_id, project_id, scope_id, kind, dedupe_key, failures FROM evidence_outbox
		WHERE delivered_at IS NULL AND ready_at<=now() ORDER BY ready_at,event_id FOR UPDATE SKIP LOCKED LIMIT 1`).
		Scan(&event.ID, &event.Project, &event.Scope, &event.Kind, &event.Dedupe, &event.Failures)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// A failed PostgreSQL read must not abort the outer transaction that
	// records the retry. Its row lock remains held while the savepoint rolls back.
	source, err := tx.Begin(ctx)
	if err != nil {
		return true, err
	}
	defer source.Rollback(context.WithoutCancel(ctx))
	err = s.projectExperimentResults(ctx, source, event)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if rollbackErr := source.Rollback(ctx); rollbackErr != nil {
			return true, errors.Join(err, rollbackErr)
		}
		delay := min(1<<min(event.Failures, 7), 120)
		_, delayErr := tx.Exec(ctx, `UPDATE evidence_outbox SET failures=failures+1,
			ready_at=now()+($2 * interval '1 second') WHERE event_id=$1`, event.ID, float64(delay))
		if delayErr == nil {
			delayErr = tx.Commit(ctx)
		}
		return true, fmt.Errorf("project outbox event %d: %w", event.ID, errors.Join(err, delayErr))
	}
	if err := source.Commit(ctx); err != nil {
		return true, err
	}
	if event.Kind == "experiment" {
		if _, err := tx.Exec(ctx, `UPDATE evidence_experiment_analyses SET projected_at=now()
			WHERE project_id=$1 AND experiment_id=$2`, event.Project, event.Scope); err != nil {
			return true, err
		}
	}
	if _, err := tx.Exec(ctx, "UPDATE evidence_outbox SET delivered_at=now() WHERE event_id=$1", event.ID); err != nil {
		return true, err
	}
	return true, tx.Commit(ctx)
}

func (s *Service) projectExperimentResults(ctx context.Context, tx pgx.Tx, event outboxEvent) error {
	rows, err := tx.Query(ctx, projectionQuery, event.Project, event.Kind, event.Scope, event.Dedupe)
	if err != nil {
		return err
	}
	defer rows.Close()
	const batchSize = 256
	group := make([]projectedRecord, 0, batchSize)
	var expected uint64
	for rows.Next() {
		var record projectedRecord
		if err := rows.Scan(&record.Kind, &record.ID, &record.Parent, &record.Payload); err != nil {
			return err
		}
		group = append(group, record)
		if len(group) == batchSize {
			if err := s.insertProjectionBatch(ctx, event, group); err != nil {
				return err
			}
			expected += uint64(len(group))
			group = group[:0]
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := s.insertProjectionBatch(ctx, event, group); err != nil {
		return err
	}
	expected += uint64(len(group))
	if expected == 0 {
		return errors.New("outbox event contains no evidence")
	}
	if event.Kind == "experiment" {
		queryContext, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		var visible uint64
		err = s.analytics.conn.QueryRow(queryContext, `SELECT count() FROM touchstone_evidence FINAL
			WHERE project_id=? AND scope=? AND event_version>=?`, event.Project, event.projectionScope(), uint64(event.ID)).Scan(&visible)
		if err != nil {
			return err
		}
		if visible != expected {
			return fmt.Errorf("projected evidence not yet visible: %d of %d records", visible, expected)
		}
	}
	return nil
}

func (s *Service) insertProjectionBatch(ctx context.Context, event outboxEvent, group []projectedRecord) error {
	if len(group) == 0 {
		return nil
	}
	timeout, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	batch, err := s.analytics.conn.PrepareBatch(timeout, `INSERT INTO touchstone_evidence
		(project_id, scope, kind, record_id, parent_id, event_version, payload)`)
	if err != nil {
		return err
	}
	defer batch.Abort()
	scope := event.projectionScope()
	for _, record := range group {
		if err := batch.Append(event.Project, scope, record.Kind, record.ID, record.Parent, uint64(event.ID), record.Payload); err != nil {
			return err
		}
	}
	return batch.Send()
}

func (event outboxEvent) projectionScope() string {
	if event.Kind == "production_trace" {
		return "trace:" + event.Scope
	}
	return "experiment:" + event.Scope
}
