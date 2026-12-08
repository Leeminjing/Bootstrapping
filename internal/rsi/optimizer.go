package rsi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"bootstrapping/internal/domainerr"
	"bootstrapping/internal/modelgateway"

	"github.com/jackc/pgx/v5"
)

const proposalPrompt = `You are optimizing a versioned agent harness. Propose improvements to the supplied harness using only the authorized aggregate evaluation and harness file inventory. Never change evaluation tasks, scoring, or any files outside the harness. Return one JSON object {"proposals":[{"title":"...", "rationale":"...", "allowed_paths":["relative/file.py","relative/directory"]}]} in preference order. Allowed paths must be normalized relative paths. Do not exceed the proposal count requested. Return no prose outside the JSON object.`

const cellPrompt = `You are implementing one approved proposal in a persistent Python kernel rooted at /workspace. Use only the listed allowed paths for modifications. Existing files outside those paths are read-only for the purpose of producing this candidate. Do not access evaluation tasks, private answers, verification, credentials, or outside resources. State from previously successful or failed calls remains in this kernel. Reply with exactly one JSON object: {"code":"Python to execute next","done":false} or {"code":"","done":true}. Repair recoverable errors with a new Cell rather than resubmitting the previous Cell.`

type generation struct {
	Content string `json:"content"`
	Error   string `json:"error,omitempty"`
}

type cellInstruction struct {
	Code string `json:"code"`
	Done bool   `json:"done"`
}

type aggregateEvidence struct {
	ExperimentID string  `json:"experiment_id"`
	Metric       string  `json:"metric"`
	Score        float64 `json:"score"`
	ValidSamples int     `json:"valid_samples"`
	TotalSamples int     `json:"total_samples"`
}

type cellDiagnostic struct {
	Number      int    `json:"cell_no"`
	Code        string `json:"code"`
	State       string `json:"state"`
	Recoverable bool   `json:"recoverable"`
	ErrorType   string `json:"error_type,omitempty"`
}

func (s *Service) GenerateChangeProposals(ctx context.Context, key runKey) error {
	if _, err := s.db.Exec(ctx, `UPDATE rsi_runs SET started_build_at=clock_timestamp(),updated_at=clock_timestamp()
		WHERE project_id=$1 AND run_id=$2 AND state='building' AND started_build_at IS NULL`, key.Project, key.ID); err != nil {
		return err
	}
	run, err := s.run(ctx, key)
	if err != nil || run.Generated || run.State != "building" {
		return err
	}
	_, files, err := s.ResolveAgentVersion(ctx, key.Project, run.AgentID, run.ReferenceVersionID)
	if err != nil {
		return err
	}
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)
	ref := agentRef(run.AgentID, run.ReferenceVersionID)
	result, err := s.eval.FindComparableBaseline(ctx, key.Project, ref, run.Plan, run.Acceptance.Metric, run.Acceptance.MinimumCoverage)
	if err != nil && !errors.Is(err, domainerr.ErrNotFound) {
		return err
	}
	var evidence *aggregateEvidence
	metric := result.Scores[run.Acceptance.Metric]
	if err == nil && !result.Cancelled && covered(metric, run.Acceptance.MinimumCoverage) {
		evidence = &aggregateEvidence{
			ExperimentID: result.ExperimentID, Metric: run.Acceptance.Metric, Score: *metric.Value,
			ValidSamples: metric.Valid, TotalSamples: metric.Expected,
		}
	}
	prompt := struct {
		Evidence *aggregateEvidence `json:"authorized_aggregate,omitempty"`
		Files    []string           `json:"harness_files"`
		Count    int                `json:"maximum_proposals"`
	}{evidence, names, run.Budget.Proposals}
	completion, err := s.modelCall(ctx, key, run, "proposals", proposalPrompt, prompt)
	if err != nil && !errors.Is(err, errBudget) && !errors.Is(err, errCancelled) {
		return err
	}
	if errors.Is(err, errBudget) {
		completion.Error = "build budget exhausted before proposal generation"
	}
	var generated struct {
		Proposals []ProposalSpec `json:"proposals"`
	}
	if completion.Error == "" && len(completion.Content) > 0 {
		if err := json.Unmarshal([]byte(completion.Content), &generated); err != nil {
			generated.Proposals = nil
			completion.Error = "optimizer returned invalid proposal JSON"
		}
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	current, err := runForUpdate(ctx, tx, key)
	if err != nil || current.Generated || current.State != "building" {
		return err
	}
	position := 0
	for _, proposed := range generated.Proposals {
		if position >= current.Budget.Proposals {
			break
		}
		if !validProposal(proposed) {
			continue
		}
		position++
		id := stableID("proposal", key.Project, key.ID, fmt.Sprint(position))
		session := stableID("session", key.Project, id)
		if _, err := tx.Exec(ctx, `INSERT INTO rsi_proposals(project_id,run_id,proposal_id,position,proposal,session_id)
			VALUES($1,$2,$3,$4,$5,$6)`, key.Project, key.ID, id, position, proposed, session); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, "UPDATE rsi_runs SET proposals_generated=true,build_error=$3,updated_at=clock_timestamp() WHERE project_id=$1 AND run_id=$2", key.Project, key.ID, completion.Error); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func validProposal(p ProposalSpec) bool {
	if strings.TrimSpace(p.Title) == "" || strings.TrimSpace(p.Rationale) == "" || len(p.AllowedPaths) == 0 {
		return false
	}
	for _, allowed := range p.AllowedPaths {
		if !validPath(allowed) {
			return false
		}
	}
	return true
}

func (s *Service) GenerateCell(ctx context.Context, key runKey, run runRecord, proposal Proposal, order int, files map[string][]byte, previous *Cell) (cellInstruction, error) {
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)
	text := map[string]string{}
	remaining := min(16000, max(0, (run.Budget.ModelTokens-int(run.TokensUsed))/3))
	for _, name := range names {
		if !inScope(name, proposal.AllowedPaths) || !utf8.Valid(files[name]) {
			continue
		}
		body := string(files[name])
		body = clipText(body, min(remaining, 4000))
		remaining -= len(body)
		if body != "" {
			text[name] = body
		}
	}
	prompt := struct {
		Proposal  ProposalSpec      `json:"proposal"`
		FileNames []string          `json:"harness_file_names"`
		Files     map[string]string `json:"in_scope_text_files"`
		Previous  *cellDiagnostic   `json:"prior_cell,omitempty"`
		Remaining int               `json:"remaining_cell_count"`
	}{proposal.ProposalSpec, names, text, nil, run.Budget.Cells - run.CellsUsed}
	if previous != nil {
		prompt.Previous = &cellDiagnostic{
			Number: previous.Number, Code: clipText(previous.Code, 1500), State: previous.State,
			Recoverable: previous.Recoverable, ErrorType: errorType(previous.Error),
		}
	}
	completion, err := s.modelCall(ctx, key, run, fmt.Sprintf("%s:next:%d", proposal.ID, order), cellPrompt, prompt)
	if err != nil {
		return cellInstruction{}, err
	}
	if completion.Error != "" {
		return cellInstruction{}, proposalFailure(completion.Error)
	}
	var next cellInstruction
	if err := json.Unmarshal([]byte(completion.Content), &next); err != nil || next.Done == (strings.TrimSpace(next.Code) != "") {
		return cellInstruction{}, proposalFailure("optimizer returned an invalid cell instruction")
	}
	return next, nil
}

func clipText(value string, maxBytes int) string {
	if len(value) <= maxBytes {
		return value
	}
	for maxBytes > 0 && !utf8.RuneStart(value[maxBytes]) {
		maxBytes--
	}
	return value[:maxBytes]
}

func errorType(message string) string {
	if message == "" {
		return ""
	}
	name, _, hasDetail := strings.Cut(message, ":")
	if !hasDetail || len(name) > 80 || name == "" {
		return "CellExecutionError"
	}
	for _, char := range name {
		if !('a' <= char && char <= 'z' || 'A' <= char && char <= 'Z' || '0' <= char && char <= '9' || char == '_') {
			return "CellExecutionError"
		}
	}
	return name
}

// A reservation precedes each external call. An uncertain upstream outcome
// consumes the reservation and is never sent again by an activity replay.
func (s *Service) modelCall(ctx context.Context, key runKey, run runRecord, operation, system string, payload any) (generation, error) {
	user, err := json.Marshal(payload)
	if err != nil {
		return generation{}, err
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return generation{}, err
	}
	defer tx.Rollback(context.Background())
	current, err := runForUpdate(ctx, tx, key)
	if err != nil {
		return generation{}, err
	}
	if current.State != "building" {
		return generation{}, errCancelled
	}
	var previous *generation
	err = tx.QueryRow(ctx, `SELECT response FROM rsi_model_calls
		WHERE project_id=$1 AND run_id=$2 AND operation=$3`, key.Project, key.ID, operation).Scan(&previous)
	if err == nil {
		if previous == nil {
			return generation{Error: "optimizer response was lost after reserving its token allowance"}, nil
		}
		return *previous, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return generation{}, err
	}
	if !time.Now().Before(current.deadline()) {
		return generation{}, errBudget
	}
	estimatedPrompt := len(system) + len(user) + 128
	maxTokens := min(4096, current.Budget.ModelTokens-int(current.TokensUsed)-estimatedPrompt)
	if maxTokens <= 0 {
		return generation{}, errBudget
	}
	reserved := estimatedPrompt + maxTokens
	if _, err := tx.Exec(ctx, "INSERT INTO rsi_model_calls(project_id,run_id,operation,allowance) VALUES($1,$2,$3,$4)", key.Project, key.ID, operation, reserved); err != nil {
		return generation{}, err
	}
	if _, err := tx.Exec(ctx, "UPDATE rsi_runs SET tokens_used=tokens_used+$3,updated_at=clock_timestamp() WHERE project_id=$1 AND run_id=$2", key.Project, key.ID, reserved); err != nil {
		return generation{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return generation{}, err
	}
	callCtx, cancel := context.WithDeadline(ctx, current.deadline())
	defer cancel()
	completion, callErr := s.optimizer.Complete(callCtx, run.OptimizerRef, []modelgateway.Message{
		{Role: "system", Content: system}, {Role: "user", Content: string(user)},
	}, maxTokens)
	result := generation{Content: completion.Content}
	used := completion.TotalTokens
	switch {
	case callErr != nil:
		used = reserved
		result = generation{Error: "optimizer gateway failed or timed out"}
	case used <= 0:
		used = reserved
		result = generation{Error: "optimizer gateway omitted token usage"}
	case used > reserved:
		result = generation{Error: "optimizer reported usage above the reserved token allowance"}
	}
	tx, err = s.db.Begin(ctx)
	if err != nil {
		return generation{}, err
	}
	defer tx.Rollback(context.Background())
	// Lock the run first, matching the lock order used at reservation.
	if _, err := runForUpdate(ctx, tx, key); err != nil {
		return generation{}, err
	}
	command, err := tx.Exec(ctx, `UPDATE rsi_model_calls SET response=$4
		WHERE project_id=$1 AND run_id=$2 AND operation=$3 AND response IS NULL`, key.Project, key.ID, operation, result)
	if err != nil {
		return generation{}, err
	}
	if command.RowsAffected() == 1 {
		if _, err := tx.Exec(ctx, "UPDATE rsi_runs SET tokens_used=tokens_used+$3,updated_at=clock_timestamp() WHERE project_id=$1 AND run_id=$2", key.Project, key.ID, int64(used)-int64(reserved)); err != nil {
			return generation{}, err
		}
	}
	return result, tx.Commit(ctx)
}
