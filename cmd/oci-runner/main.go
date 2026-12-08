// The static OCI runner adapts a frozen command in an arbitrary OCI image
// to the Touchstone Runner protocol.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	runnerv1 "bootstrapping/api/runner/v1"
	"bootstrapping/internal/sandbox"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

const resultLimit = sandbox.MaxMessageBytes - (64 << 10)

type inbox struct {
	sandbox.Request
	TimeoutMillis int64 `json:"timeout_ms"`
}

type broker struct {
	client      runnerv1.RunnerServiceClient
	environment string
	executor    string
	token       string
	workspace   string
}

func main() {
	if len(os.Args) == 3 && os.Args[1] == "install" {
		if err := install(os.Args[2]); err != nil {
			log.Fatal(err)
		}
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func install(destination string) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	source, err := os.Open(exe)
	if err != nil {
		return err
	}
	defer source.Close()
	target, err := os.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0755)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(target, source)
	return errors.Join(copyErr, target.Close())
}

func run(ctx context.Context) error {
	if err := disableProcessDump(); err != nil {
		return fmt.Errorf("shield runner credentials: %w", err)
	}
	address := os.Getenv("RUNNER_CALLBACK_ADDR")
	envID := os.Getenv("RUNNER_ENVIRONMENT_ID")
	token := os.Getenv("RUNNER_TOKEN")
	executor := os.Getenv("RUNNER_EXECUTOR")
	workspace := os.Getenv("RUNNER_WORKSPACE")
	if address == "" || envID == "" || token == "" || (executor != "agent" && executor != "task") {
		return errors.New("missing OCI runner environment credential or executor")
	}
	if workspace == "" {
		workspace = "/workspace"
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if pem := os.Getenv("RUNNER_TLS_CA_PEM"); pem != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(pem)) {
			return errors.New("invalid OCI runner trust root")
		}
		config.RootCAs = pool
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(credentials.NewTLS(config)),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(sandbox.MaxMessageBytes), grpc.MaxCallSendMsgSize(sandbox.MaxMessageBytes),
		))
	if err != nil {
		return err
	}
	defer conn.Close()
	r := broker{
		client: runnerv1.NewRunnerServiceClient(conn), environment: envID,
		executor: executor, token: token, workspace: workspace,
	}
	return r.serve(ctx)
}

func (r broker) serve(ctx context.Context) error {
	for ctx.Err() == nil {
		rpc, cancel := context.WithTimeout(ctx, 10*time.Second)
		op, err := r.client.Claim(rpc, &runnerv1.ClaimRequest{
			EnvironmentId: r.environment, Token: r.token, Executor: r.executor,
		})
		cancel()
		if status.Code(err) == codes.PermissionDenied {
			return err
		}
		if err != nil {
			if err := pause(ctx); err != nil {
				return err
			}
			continue
		}
		if op.Id == "" {
			continue
		}
		result := failed("invalid OCI runner operation")
		var req inbox
		if err := json.Unmarshal(op.RequestJson, &req); err == nil && req.TimeoutMillis > 0 {
			mode, stop := context.WithTimeout(ctx, time.Duration(req.TimeoutMillis)*time.Millisecond)
			result = execute(mode, r.workspace, req.Request)
			stop()
		}
		if err := r.complete(ctx, op.Id, result); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (r broker) complete(ctx context.Context, id string, result sandbox.Result) error {
	data, err := json.Marshal(result)
	if err != nil || len(data) > resultLimit {
		data, _ = json.Marshal(failed("OCI runner result exceeded limits or was invalid"))
	}
	req := &runnerv1.CompleteRequest{
		EnvironmentId: r.environment, Token: r.token, OperationId: id, Executor: r.executor, ResultJson: data,
	}
	for ctx.Err() == nil {
		rpc, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err := r.client.Complete(rpc, req)
		cancel()
		switch status.Code(err) {
		case codes.OK:
			return nil
		case codes.PermissionDenied, codes.FailedPrecondition, codes.InvalidArgument:
			return err
		}
		if err := pause(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func pause(ctx context.Context) error {
	t := time.NewTimer(time.Second)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func failed(message string) sandbox.Result {
	return sandbox.Result{Error: cleanLog(message), ExitCode: 1}
}

func cleanLog(value string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(value, "\uFFFD"), "\x00", "\uFFFD")
}
