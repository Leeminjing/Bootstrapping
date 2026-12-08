package rsi

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"bootstrapping/internal/httpapi"
	"bootstrapping/internal/sandbox"

	"github.com/jackc/pgx/v5"
)

type proposalFailure string

func (e proposalFailure) Error() string { return string(e) }

const cellColumns = "cell_no,code,state,stdout,stderr,output,error,recoverable,checkpoint_ref,transcript_ref,created_at"

func (s *Service) BuildProposal(ctx context.Context, key runKey, proposal Proposal) error {
	run, err := s.run(ctx, key)
	if err != nil || run.State != "building" {
		return err
	}
	deadline := run.deadline()
	buildCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := s.buildProposal(buildCtx, key, run, proposal); err != nil {
		var failed proposalFailure
		switch {
		case errors.Is(err, errCancelled), ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, errBudget), errors.Is(buildCtx.Err(), context.DeadlineExceeded):
			return s.FinalizeOptimizationSession(ctx, key, run, proposal, nil, "build budget exhausted")
		case errors.As(err, &failed):
			return s.FinalizeOptimizationSession(ctx, key, run, proposal, nil, failed.Error())
		case errors.Is(err, sandbox.ErrEnvironmentLost):
			return s.FinalizeOptimizationSession(ctx, key, run, proposal, nil, "persistent optimizer environment was lost")
		case errors.Is(err, sandbox.ErrEnvironmentMissing), errors.Is(err, sandbox.ErrOperationUncertain), errors.Is(err, sandbox.ErrOperationTimeout):
			return s.FinalizeOptimizationSession(ctx, key, run, proposal, nil, "optimizer operation could not be safely resumed")
		default:
			return err
		}
	}
	return nil
}

func (s *Service) buildProposal(ctx context.Context, key runKey, run runRecord, proposal Proposal) error {
	state, err := s.proposalState(ctx, key.Project, proposal.ID)
	if err != nil {
		return err
	}
	if terminalProposal(state) {
		return s.releaseSession(ctx, key.Project, proposal.SessionID)
	}
	_, reference, err := s.ResolveAgentVersion(ctx, key.Project, run.AgentID, run.ReferenceVersionID)
	if err != nil {
		return err
	}
	env, err := s.OpenOptimizationSession(ctx, key, run, proposal, reference)
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		run, err = s.run(ctx, key)
		if err != nil {
			return err
		}
		if run.State != "building" {
			return errCancelled
		}
		previous, err := s.lastCell(ctx, key.Project, proposal.SessionID)
		if err != nil {
			return err
		}
		if previous != nil && previous.State == "running" {
			if _, err := s.ExecuteCell(ctx, key, run, proposal, env, previous.Number, previous.Code); err != nil {
				return err
			}
			continue
		}
		if previous != nil && previous.State != "succeeded" && !previous.Recoverable {
			return proposalFailure("the optimizer kernel did not recover from its last Cell")
		}
		next := 1
		files := reference
		if previous != nil {
			next = previous.Number + 1
			files, err = s.snapshot(ctx, env, "workspace-"+strconv.Itoa(previous.Number))
			if err != nil {
				return err
			}
		}
		instruction, err := s.GenerateCell(ctx, key, run, proposal, next, files, previous)
		if err != nil {
			return err
		}
		if instruction.Done {
			if previous != nil && previous.State != "succeeded" {
				return proposalFailure("optimizer ended before repairing its failed Cell")
			}
			if err := validateScope(reference, files, proposal.AllowedPaths); err != nil {
				return proposalFailure(err.Error())
			}
			return s.FinalizeOptimizationSession(ctx, key, run, proposal, files, "")
		}
		if _, err := s.ExecuteCell(ctx, key, run, proposal, env, next, instruction.Code); err != nil {
			return err
		}
	}
}

func (s *Service) OpenOptimizationSession(ctx context.Context, key runKey, run runRecord, proposal Proposal, reference map[string][]byte) (sandbox.Environment, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return sandbox.Environment{}, err
	}
	defer tx.Rollback(context.Background())
	current, err := runForUpdate(ctx, tx, key)
	if err != nil {
		return sandbox.Environment{}, err
	}
	if current.State != "building" {
		return sandbox.Environment{}, errCancelled
	}
	if _, err := tx.Exec(ctx, "UPDATE rsi_proposals SET state='building' WHERE project_id=$1 AND proposal_id=$2 AND state='queued'", key.Project, proposal.ID); err != nil {
		return sandbox.Environment{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO rsi_sessions(project_id,session_id,optimizer_ref)
		VALUES($1,$2,$3) ON CONFLICT (project_id,session_id) DO NOTHING`, key.Project, proposal.SessionID, run.OptimizerRef); err != nil {
		return sandbox.Environment{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return sandbox.Environment{}, err
	}
	var state, priorID string
	if err := s.db.QueryRow(ctx, `SELECT r.state,s.environment_id FROM rsi_runs r
		JOIN rsi_sessions s ON s.project_id=r.project_id AND s.session_id=$3
		WHERE r.project_id=$1 AND r.run_id=$2`, key.Project, key.ID, proposal.SessionID).Scan(&state, &priorID); err != nil {
		return sandbox.Environment{}, rowError(err)
	}
	if state != "building" {
		return sandbox.Environment{}, errCancelled
	}
	spec := sessionSpec(key.Project, proposal.SessionID)
	spec.Deadline = run.deadline()
	env := sandbox.EnvironmentFor(spec)
	if priorID != "" {
		if priorID != env.ID {
			return sandbox.Environment{}, errors.New("optimization environment identity changed")
		}
		return env, nil
	}
	env, err = s.builds.EnsureEnvironment(ctx, spec)
	if err != nil {
		return sandbox.Environment{}, err
	}
	result, err := s.builds.ExecuteEnvironment(ctx, env, "restore-reference", sandbox.Request{Kind: "files", Files: reference, Timeout: time.Until(run.deadline())})
	if err != nil {
		return sandbox.Environment{}, err
	}
	if result.Error != "" || result.ExitCode != 0 {
		return sandbox.Environment{}, proposalFailure("runner could not restore the sealed reference bundle")
	}
	updated, err := s.db.Exec(ctx, "UPDATE rsi_sessions SET environment_id=$3 WHERE project_id=$1 AND session_id=$2 AND state='running'", key.Project, proposal.SessionID, env.ID)
	if err != nil {
		return sandbox.Environment{}, err
	}
	if updated.RowsAffected() == 0 {
		return sandbox.Environment{}, errCancelled
	}
	return env, nil
}

func (s *Service) ExecuteCell(ctx context.Context, key runKey, run runRecord, proposal Proposal, env sandbox.Environment, order int, code string) (Cell, error) {
	cell, err := s.claimCell(ctx, key, proposal, order, code)
	if err != nil || cell.State != "running" {
		return cell, err
	}
	if !time.Now().Before(run.deadline()) {
		return Cell{}, errBudget
	}
	op := strconv.Itoa(order)
	result, err := s.builds.ExecuteEnvironment(ctx, env, "cell-"+op, sandbox.Request{Kind: "cell", CellNo: order, Code: cell.Code, Timeout: time.Until(run.deadline())})
	if err != nil {
		return Cell{}, err
	}
	state := "succeeded"
	if result.Error != "" || result.ExitCode != 0 {
		state = "failed"
	}
	transcript, err := json.Marshal(struct {
		CellNo      int             `json:"cell_no"`
		Code        string          `json:"code"`
		Stdout      string          `json:"stdout"`
		Stderr      string          `json:"stderr"`
		Output      json.RawMessage `json:"output,omitempty"`
		Error       string          `json:"error,omitempty"`
		ExitCode    int             `json:"exit_code"`
		Recoverable bool            `json:"recoverable"`
	}{cell.Number, cell.Code, result.Stdout, result.Stderr, result.Output, result.Error, result.ExitCode, result.Recoverable})
	if err != nil {
		return Cell{}, err
	}
	transcriptRef, err := s.blobs.Put(ctx, key.Project, transcript)
	if err != nil {
		return Cell{}, err
	}
	var checkpoint *string
	files, snapshotErr := s.snapshot(ctx, env, "workspace-"+op)
	if snapshotErr == nil {
		ref, err := s.storeBundle(ctx, key.Project, files)
		if err != nil {
			return Cell{}, err
		}
		checkpoint = &ref
	} else if state == "succeeded" || result.Recoverable {
		return Cell{}, snapshotErr
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return Cell{}, err
	}
	defer tx.Rollback(context.Background())
	if _, err := runForUpdate(ctx, tx, key); err != nil {
		return Cell{}, err
	}
	cell, err = scanCell(tx.QueryRow(ctx, `UPDATE rsi_cells SET state=$4,stdout=$5,stderr=$6,error=$7,recoverable=$8,checkpoint_ref=$9,output=$10,transcript_ref=$11
		WHERE project_id=$1 AND session_id=$2 AND cell_no=$3 AND state='running' RETURNING `+cellColumns,
		key.Project, proposal.SessionID, order, state, result.Stdout, result.Stderr, result.Error, result.Recoverable, checkpoint, result.Output, transcriptRef))
	if errors.Is(err, httpapi.ErrNotFound) {
		return scanCell(tx.QueryRow(ctx, "SELECT "+cellColumns+" FROM rsi_cells WHERE project_id=$1 AND session_id=$2 AND cell_no=$3",
			key.Project, proposal.SessionID, order))
	}
	if err != nil {
		return Cell{}, err
	}
	if checkpoint != nil {
		if _, err := tx.Exec(ctx, "UPDATE rsi_sessions SET checkpoint_ref=$3 WHERE project_id=$1 AND session_id=$2", key.Project, proposal.SessionID, *checkpoint); err != nil {
			return Cell{}, err
		}
	}
	if _, err := tx.Exec(ctx, "UPDATE rsi_runs SET updated_at=clock_timestamp() WHERE project_id=$1 AND run_id=$2", key.Project, key.ID); err != nil {
		return Cell{}, err
	}
	return cell, tx.Commit(ctx)
}

func (s *Service) claimCell(ctx context.Context, key runKey, proposal Proposal, order int, code string) (Cell, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return Cell{}, err
	}
	defer tx.Rollback(context.Background())
	run, err := runForUpdate(ctx, tx, key)
	if err != nil {
		return Cell{}, err
	}
	if run.State != "building" {
		return Cell{}, errCancelled
	}
	cell, err := scanCell(tx.QueryRow(ctx, "SELECT "+cellColumns+" FROM rsi_cells WHERE project_id=$1 AND session_id=$2 AND cell_no=$3", key.Project, proposal.SessionID, order))
	if err == nil {
		if cell.Code != code {
			return Cell{}, conflict("Cell number already has different code")
		}
		return cell, nil
	}
	if !errors.Is(err, httpapi.ErrNotFound) {
		return Cell{}, err
	}
	if run.CellsUsed >= run.Budget.Cells || !time.Now().Before(run.deadline()) {
		return Cell{}, errBudget
	}
	cell, err = scanCell(tx.QueryRow(ctx, `INSERT INTO rsi_cells(project_id,session_id,cell_no,code)
		VALUES($1,$2,$3,$4) RETURNING `+cellColumns, key.Project, proposal.SessionID, order, code))
	if err != nil {
		return Cell{}, err
	}
	if _, err := tx.Exec(ctx, "UPDATE rsi_runs SET cells_used=cells_used+1,updated_at=clock_timestamp() WHERE project_id=$1 AND run_id=$2", key.Project, key.ID); err != nil {
		return Cell{}, err
	}
	return cell, tx.Commit(ctx)
}

func (s *Service) FinalizeOptimizationSession(ctx context.Context, key runKey, run runRecord, proposal Proposal, files map[string][]byte, failure string) error {
	var reference Version
	var digest string
	if failure == "" {
		var err error
		reference, _, err = s.ResolveAgentVersion(ctx, key.Project, run.AgentID, run.ReferenceVersionID)
		if err != nil {
			return err
		}
		digest, err = s.storeBundle(ctx, key.Project, files)
		if err != nil {
			return err
		}
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	current, err := runForUpdate(ctx, tx, key)
	if err != nil {
		return err
	}
	if current.State != "building" {
		return errCancelled
	}
	var state string
	if err := tx.QueryRow(ctx, "SELECT state FROM rsi_proposals WHERE project_id=$1 AND proposal_id=$2 FOR UPDATE", key.Project, proposal.ID).Scan(&state); err != nil {
		return rowError(err)
	}
	if !terminalProposal(state) {
		var versionID *string
		if failure == "" {
			version, err := s.SealAgentVersion(ctx, tx, key.Project, run.AgentID, &run.ReferenceVersionID, "proposal:"+proposal.ID, digest, reference.Image, reference.Command)
			if err != nil {
				return err
			}
			state, versionID = "sealed", &version.ID
		} else {
			state = "failed"
		}
		if _, err := tx.Exec(ctx, `UPDATE rsi_proposals SET state=$3,candidate_version_id=$4,error=$5
			WHERE project_id=$1 AND proposal_id=$2`, key.Project, proposal.ID, state, versionID, failure); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE rsi_sessions SET state=$3 WHERE project_id=$1 AND session_id=$2", key.Project, proposal.SessionID, state); err != nil {
			return err
		}
		if failure != "" {
			if _, err := tx.Exec(ctx, `UPDATE rsi_cells SET state='interrupted',error=$3
				WHERE project_id=$1 AND session_id=$2 AND state='running'`, key.Project, proposal.SessionID, failure); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, "UPDATE rsi_runs SET updated_at=clock_timestamp() WHERE project_id=$1 AND run_id=$2", key.Project, key.ID); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	return s.releaseSession(ctx, key.Project, proposal.SessionID)
}

func (s *Service) snapshot(ctx context.Context, env sandbox.Environment, key string) (map[string][]byte, error) {
	result, err := s.builds.ExecuteEnvironment(ctx, env, key, sandbox.Request{Kind: "snapshot"})
	if err != nil {
		return nil, err
	}
	if result.Error != "" || result.ExitCode != 0 {
		return nil, proposalFailure("runner could not capture a workspace checkpoint")
	}
	if result.Files == nil {
		result.Files = map[string][]byte{}
	}
	return result.Files, nil
}

func sessionSpec(project, session string) sandbox.Spec {
	return sandbox.Spec{ProjectID: project, OwnerID: session, Role: sandbox.Optimizer}
}

func (s *Service) releaseSession(ctx context.Context, project, session string) error {
	var pending bool
	if err := s.db.QueryRow(ctx, "SELECT cleanup_pending FROM rsi_sessions WHERE project_id=$1 AND session_id=$2", project, session).Scan(&pending); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	}
	if !pending {
		return nil
	}
	if err := s.builds.ReleaseEnvironment(ctx, sandbox.EnvironmentFor(sessionSpec(project, session))); err != nil {
		return err
	}
	_, err := s.db.Exec(ctx, "UPDATE rsi_sessions SET cleanup_pending=false WHERE project_id=$1 AND session_id=$2", project, session)
	return err
}

func (s *Service) proposalState(ctx context.Context, project, proposal string) (string, error) {
	var state string
	err := s.db.QueryRow(ctx, "SELECT state FROM rsi_proposals WHERE project_id=$1 AND proposal_id=$2", project, proposal).Scan(&state)
	return state, rowError(err)
}

func terminalProposal(state string) bool {
	return state == "sealed" || state == "failed" || state == "cancelled"
}

func (s *Service) lastCell(ctx context.Context, project, session string) (*Cell, error) {
	cell, err := scanCell(s.db.QueryRow(ctx, "SELECT "+cellColumns+" FROM rsi_cells WHERE project_id=$1 AND session_id=$2 ORDER BY cell_no DESC LIMIT 1", project, session))
	if errors.Is(err, httpapi.ErrNotFound) {
		return nil, nil
	}
	return &cell, err
}

func (s *Service) GetOptimizationSession(ctx context.Context, project, session string, cursor, limit int) (Session, error) {
	detail := Session{ID: session, Cells: []Cell{}}
	err := s.db.QueryRow(ctx, `SELECT p.proposal_id,s.optimizer_ref,s.state,s.environment_id,s.checkpoint_ref,s.created_at
		FROM rsi_sessions s JOIN rsi_proposals p USING(project_id,session_id) WHERE s.project_id=$1 AND s.session_id=$2`, project, session).
		Scan(&detail.ProposalID, &detail.OptimizerRef, &detail.State, &detail.EnvironmentID, &detail.CheckpointRef, &detail.CreatedAt)
	if err != nil {
		return detail, rowError(err)
	}
	rows, err := s.db.Query(ctx, "SELECT "+cellColumns+` FROM rsi_cells WHERE project_id=$1 AND session_id=$2
		AND cell_no>$3 ORDER BY cell_no LIMIT $4`, project, session, cursor, limit+1)
	if err != nil {
		return detail, err
	}
	defer rows.Close()
	for rows.Next() {
		cell, err := scanCell(rows)
		if err != nil {
			return detail, err
		}
		detail.Cells = append(detail.Cells, cell)
	}
	if len(detail.Cells) > limit {
		detail.Cells = detail.Cells[:limit]
		detail.NextCursor = detail.Cells[limit-1].Number
	}
	return detail, rows.Err()
}

func (s *Service) GetCell(ctx context.Context, project, session string, order int) (Cell, error) {
	return scanCell(s.db.QueryRow(ctx, "SELECT "+cellColumns+" FROM rsi_cells WHERE project_id=$1 AND session_id=$2 AND cell_no=$3", project, session, order))
}

func scanCell(row rowScanner) (Cell, error) {
	var c Cell
	err := row.Scan(&c.Number, &c.Code, &c.State, &c.Stdout, &c.Stderr, &c.Output, &c.Error, &c.Recoverable, &c.CheckpointRef, &c.TranscriptRef, &c.CreatedAt)
	return c, rowError(err)
}
