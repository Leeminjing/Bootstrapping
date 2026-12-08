package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	runnerv1 "bootstrapping/api/runner/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ExecuteEnvironment starts one journaled operation, or reads the result of
// the same operation on transport retry. Payload changes under a stable key
// are rejected.
func (c *Controller) ExecuteEnvironment(ctx context.Context, env Environment, operation string, req Request) (Result, error) {
	row, err := c.readEnvironment(ctx, env)
	if err != nil {
		return Result{}, err
	}
	if strings.TrimSpace(operation) == "" || len(operation) > 256 || req.Timeout < 0 {
		return Result{}, errors.New("invalid sandbox operation ID or timeout")
	}
	executor, err := selectExecutor(row, req)
	if err != nil {
		return Result{}, err
	}
	request, err := json.Marshal(wireRequest{req, req.Timeout.Milliseconds()})
	if err != nil {
		return Result{}, err
	}
	if len(request) > maxPayloadBytes {
		return Result{}, errors.New("sandbox operation payload exceeds message limit")
	}
	deadline := row.deadline
	if req.Timeout > 0 {
		deadline = earlier(row.deadline, time.Now().Add(req.Timeout))
	}
	if _, err := c.pool.Exec(ctx, `
		INSERT INTO sandbox_operations (environment_id,operation_id,executor,request,deadline,state)
		SELECT id,$2,$3,$4,$5,'queued' FROM sandbox_environments
		WHERE id=$1 AND state='active' AND deadline > clock_timestamp()
		ON CONFLICT (environment_id,operation_id) DO NOTHING`, env.ID, operation, executor, request, deadline); err != nil {
		return Result{}, fmt.Errorf("journal sandbox operation: %w", err)
	}

	nextPodCheck := time.Time{}
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for {
		var state string
		var same bool
		var expires time.Time
		var result []byte
		err := c.pool.QueryRow(ctx, `
			SELECT state,deadline,result,executor=$3 AND request-'timeout_ms'=$4::jsonb-'timeout_ms'
			FROM sandbox_operations WHERE environment_id=$1 AND operation_id=$2`,
			env.ID, operation, executor, request).Scan(&state, &expires, &result, &same)
		if errors.Is(err, pgx.ErrNoRows) {
			return Result{}, ErrEnvironmentLost
		}
		if err != nil {
			return Result{}, err
		}
		if !same {
			return Result{}, ErrConflict
		}
		if state == "completed" {
			var outcome Result
			err := json.Unmarshal(result, &outcome)
			return outcome, err
		}
		now := time.Now()
		if !now.Before(expires) {
			if state == "claimed" {
				return Result{}, ErrOperationUncertain
			}
			return Result{}, ErrOperationTimeout
		}
		if !now.Before(nextPodCheck) {
			if err := c.requireLivePod(ctx, row); err != nil {
				return Result{}, err
			}
			nextPodCheck = now.Add(time.Second)
		}
		select {
		case <-ctx.Done():
			return Result{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

// ExchangeEnvironmentFiles uses the same identity and journal as execution so
// a worker can recover snapshots and file operations after disconnection.
func (c *Controller) ExchangeEnvironmentFiles(ctx context.Context, env Environment, operation string, files map[string][]byte, paths []string) (map[string][]byte, error) {
	result, err := c.ExecuteEnvironment(ctx, env, operation, Request{Kind: "files", Files: files, ReadFiles: paths})
	if err != nil {
		return nil, err
	}
	if result.Error != "" {
		return nil, errors.New(result.Error)
	}
	return result.Files, nil
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func selectExecutor(row environmentRow, req Request) (string, error) {
	switch req.Kind {
	case "files", "snapshot":
	case "cell":
		if row.Role != Optimizer || req.CellNo < 1 || req.Code == "" {
			return "", errors.New("a numbered Cell with code requires an optimization environment")
		}
	case "agent", "prepare":
		if row.Role != Agent {
			return "", errors.New("invalid environment role for agent operation")
		}
	case "verifier":
		if row.Role != Agent && row.Role != Verifier {
			return "", errors.New("invalid environment role for verifier operation")
		}
	default:
		return "", errors.New("unknown sandbox operation")
	}
	if req.Target == "" || req.Target == row.primaryExecutor {
		return row.primaryExecutor, nil
	}
	if row.primaryExecutor == executorAgent && req.Target == executorTask {
		return executorTask, nil
	}
	return "", errors.New("invalid sandbox executor")
}

func (c *Controller) AuthorizeModel(ctx context.Context, token, model string) (int, json.RawMessage, error) {
	if len(token) != 43 || model == "" {
		return 0, nil, ErrUnauthorized
	}
	var limit int
	var options []byte
	err := c.pool.QueryRow(ctx, `
		SELECT COALESCE((spec->>'max_output_tokens')::int,4096),spec->'model_parameters'
		FROM sandbox_environments WHERE model_token=$1 AND spec->>'model'=$2
		AND role IN ('agent','optimizer') AND state='active' AND deadline>clock_timestamp()`,
		token, model).Scan(&limit, &options)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil, ErrUnauthorized
	}
	return limit, options, err
}

type runnerServer struct {
	runnerv1.UnimplementedRunnerServiceServer
	controller *Controller
}

func (c *Controller) RegisterRunnerServer(server grpc.ServiceRegistrar) {
	runnerv1.RegisterRunnerServiceServer(server, &runnerServer{controller: c})
}

func lockExecutor(ctx context.Context, tx pgx.Tx, envID, token, executor string) (string, error) {
	if !strings.HasPrefix(envID, "ts-") || len(envID) != 59 || len(token) != 43 {
		return "", ErrUnauthorized
	}
	var chosen string
	err := tx.QueryRow(ctx, `
		SELECT CASE WHEN $2=primary_token THEN primary_executor ELSE 'task' END
		FROM sandbox_environments
		WHERE id=$1 AND state='active' AND deadline>clock_timestamp()
		AND (($2=primary_token AND ($3=primary_executor OR ($3='' AND primary_executor='optimizer')))
		  OR ($2=task_token AND $3='task' AND primary_executor='agent'))
		FOR UPDATE`, envID, token, executor).Scan(&chosen)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrUnauthorized
	}
	return chosen, err
}

func (s *runnerServer) Claim(ctx context.Context, req *runnerv1.ClaimRequest) (*runnerv1.Operation, error) {
	ticker := time.NewTicker(750 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		op, err := s.claim(ctx, req)
		if err != nil {
			return nil, runnerError(err)
		}
		if op.Id != "" {
			return op, nil
		}
		select {
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
			return op, nil
		case <-ticker.C:
		}
	}
}

func (s *runnerServer) claim(ctx context.Context, req *runnerv1.ClaimRequest) (*runnerv1.Operation, error) {
	op := new(runnerv1.Operation)
	var deadline time.Time
	err := pgx.BeginFunc(ctx, s.controller.pool, func(tx pgx.Tx) error {
		executor, err := lockExecutor(ctx, tx, req.EnvironmentId, req.Token, req.Executor)
		if err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `
			UPDATE sandbox_operations SET state='claimed'
			WHERE (environment_id,operation_id) = (
				SELECT environment_id,operation_id FROM sandbox_operations
				WHERE environment_id=$1 AND executor=$2 AND state='queued' AND deadline>clock_timestamp()
				AND NOT EXISTS (SELECT 1 FROM sandbox_operations WHERE environment_id=$1 AND state='claimed')
				ORDER BY ordinal LIMIT 1
			)
			RETURNING operation_id,request,deadline`, req.EnvironmentId, executor).
			Scan(&op.Id, &op.RequestJson, &deadline)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	})
	if err != nil || op.Id == "" {
		return op, err
	}
	var request wireRequest
	if err := json.Unmarshal(op.RequestJson, &request); err != nil {
		return nil, err
	}
	remaining := time.Until(deadline)
	// The isolated process must return its terminal diagnostics before the
	// journal revokes the execution identity at the outer deadline.
	margin := min(remaining/10, 500*time.Millisecond)
	request.TimeoutMillis = max(1, (remaining - margin).Milliseconds())
	op.RequestJson, err = json.Marshal(request)
	return op, err
}

func (s *runnerServer) Complete(ctx context.Context, req *runnerv1.CompleteRequest) (*runnerv1.CompleteResponse, error) {
	var result *Result
	if len(req.ResultJson) > maxPayloadBytes || json.Unmarshal(req.ResultJson, &result) != nil || result == nil {
		return nil, status.Error(codes.InvalidArgument, "invalid sandbox result")
	}
	err := pgx.BeginFunc(ctx, s.controller.pool, func(tx pgx.Tx) error {
		executor, err := lockExecutor(ctx, tx, req.EnvironmentId, req.Token, req.Executor)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `
			UPDATE sandbox_operations SET state='completed',result=$4
			WHERE environment_id=$1 AND operation_id=$2 AND executor=$3
			AND state='claimed' AND deadline>clock_timestamp()`, req.EnvironmentId, req.OperationId, executor, req.ResultJson)
		if err != nil || tag.RowsAffected() == 1 {
			return err
		}
		var same bool
		err = tx.QueryRow(ctx, `
			SELECT state='completed' AND result=$4::jsonb FROM sandbox_operations
			WHERE environment_id=$1 AND operation_id=$2 AND executor=$3`,
			req.EnvironmentId, req.OperationId, executor, req.ResultJson).Scan(&same)
		if err == nil && same {
			return nil
		}
		if err == nil || errors.Is(err, pgx.ErrNoRows) {
			return ErrConflict
		}
		return err
	})
	if err != nil {
		return nil, runnerError(err)
	}
	return new(runnerv1.CompleteResponse), nil
}

func runnerError(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, ErrUnauthorized):
		return status.Error(codes.PermissionDenied, "invalid runner execution credential")
	case errors.Is(err, ErrConflict):
		return status.Error(codes.FailedPrecondition, "operation cannot accept this result")
	default:
		return status.Error(codes.Unavailable, "runner control plane unavailable")
	}
}
