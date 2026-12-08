package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"bootstrapping/internal/catalog"
	"bootstrapping/internal/db"
	"bootstrapping/internal/evaluation"
	"bootstrapping/internal/evidence"
	"bootstrapping/internal/sandbox"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

const (
	postgresDSN     = "postgres://bootstrapping:integration-only@127.0.0.1:55432/bootstrapping?sslmode=disable"
	clickhouseDSN   = "clickhouse://bootstrapping:integration-only@127.0.0.1:59000/bootstrapping"
	temporalAddress = "127.0.0.1:57233"
	temporalSpace   = "bootstrapping"
	objectEndpoint  = "http://127.0.0.1:59010"
	issuer          = "http://localhost:58080/realms/bootstrapping"
	browserClient   = "bootstrapping-workbench"
	apiAudience     = "bootstrapping-api"
	fixtureImage    = "fixtures.example.invalid/touchstone/smoke@sha256:8bb5158fdc564600e31dac95e00529d41b3a745ba3206c90f7944cb2f3b2a4e4"
)

var testHTTP = &http.Client{Timeout: 50 * time.Second}

type touchstoneFixture struct {
	origin   string
	queue    string
	evidence *evidence.Service
	service  *evaluation.Service
}

func startTouchstone(t *testing.T, projectEvidence bool) touchstoneFixture {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "bootstrapping")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "integration-only")
	t.Setenv("AWS_SESSION_TOKEN", "")
	pool, dsn, queue := openFixturePostgres(t)
	ctx := t.Context()
	blobs, err := evidence.NewObjectStore(ctx, evidence.S3Config{Endpoint: objectEndpoint, Region: "us-east-1", Bucket: "bootstrapping", ForcePathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	var analytics *evidence.Analytics
	if projectEvidence {
		analytics, err = evidence.OpenClickHouse(ctx, clickhouseDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = analytics.Close() })
	}
	store := evidence.New(pool, blobs, analytics)
	control := &fixtureSandbox{attempts: map[string]int{}}
	service := evaluation.New(pool, catalog.New(pool, store, nil), store, evaluation.NewSandboxRunner(control, blobs))
	fixture := touchstoneFixture{origin: launchAPI(t, dsn, queue), queue: queue, service: service}
	if projectEvidence {
		fixture.evidence = store
	}
	return fixture
}

func openFixturePostgres(t *testing.T) (*pgxpool.Pool, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	admin, err := db.Open(ctx, postgresDSN)
	if err != nil {
		t.Fatalf("open Compose PostgreSQL: %v", err)
	}
	t.Cleanup(admin.Close)
	schema := "smoke_" + strings.ToLower(rand.Text())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("clean up PostgreSQL fixture: %v", err)
		}
	})
	dsn := postgresDSN + "&search_path=" + schema
	pool, err := db.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := db.Migrate(ctx, pool, false); err != nil {
		t.Fatal(err)
	}
	return pool, dsn, "touchstone-" + schema
}

func (f touchstoneFixture) startWorker(t *testing.T) client.Client {
	t.Helper()
	dial, stopDial := context.WithTimeout(t.Context(), 15*time.Second)
	defer stopDial()
	connection, err := client.DialContext(dial, client.Options{HostPort: temporalAddress, Namespace: temporalSpace})
	if err != nil {
		t.Fatalf("open Compose Temporal: %v", err)
	}
	t.Cleanup(connection.Close)
	poller := worker.New(connection, f.queue, worker.Options{WorkerStopTimeout: 5 * time.Second})
	f.service.RegisterWorker(poller)
	if err := poller.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(poller.Stop)
	ctx, cancel := context.WithCancel(t.Context())
	var tasks sync.WaitGroup
	run := func(name string, task func() error) {
		tasks.Go(func() {
			if err := task(); err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("%s: %v", name, err)
			}
		})
	}
	run("job dispatch", func() error { return f.service.Dispatch(ctx, connection, f.queue) })
	if f.evidence != nil {
		run("evidence projection", func() error { return f.evidence.RunProjector(ctx) })
	}
	t.Cleanup(func() {
		cancel()
		tasks.Wait()
	})
	return connection
}

func launchAPI(t *testing.T, dsn, queue string) string {
	t.Helper()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	tls := filepath.Join(root, "deploy", "compose", "tls", "client")
	if _, err := os.Stat(filepath.Join(tls, "ca.crt")); err != nil {
		t.Fatal("generate the local test certificates with deploy/compose/buildkit-tls.ps1 before starting this integration test")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	dir := t.TempDir()
	config := map[string]map[string]string{
		"http":       {"listen_addr": addr},
		"oidc":       {"issuer_url": issuer, "api_audience": apiAudience, "browser_client_id": browserClient},
		"postgres":   {"dsn": dsn},
		"temporal":   {"address": temporalAddress, "namespace": temporalSpace, "job_task_queue": queue},
		"s3":         {"endpoint": objectEndpoint, "region": "us-east-1", "bucket": "bootstrapping"},
		"clickhouse": {"dsn": clickhouseDSN},
		"buildkit":   {"address": "tcp://127.0.0.1:51234", "tls_ca_file": filepath.Join(tls, "ca.crt"), "tls_cert_file": filepath.Join(tls, "tls.crt"), "tls_key_file": filepath.Join(tls, "tls.key")},
		"registry":   {"repository_prefix": "127.0.0.1:55000/bootstrapping"},
	}
	data, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(configPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	binary := filepath.Join(dir, "touchstone-api.exe")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binary, "./cmd/touchstone-api")
	build.Dir = root
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("compile Touchstone API: %v\n%s", err, output)
	}
	logPath := filepath.Join(dir, "touchstone-api.log")
	logs, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = logs.Close() })
	command := exec.CommandContext(t.Context(), binary, "--config", configPath)
	command.Dir, command.Stdout, command.Stderr = root, logs, logs
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		_ = command.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		_ = command.Process.Kill()
		<-done
		if t.Failed() {
			output, _ := os.ReadFile(logPath)
			t.Logf("Touchstone API log:\n%s", output)
		}
	})
	origin := "http://" + addr
	deadline := time.Now().Add(30 * time.Second)
	check := http.Client{Timeout: time.Second}
	for time.Now().Before(deadline) {
		select {
		case <-done:
			t.Fatal("Touchstone API exited during startup")
		default:
		}
		res, err := check.Get(origin + "/readyz")
		if err == nil {
			_ = res.Body.Close()
			if res.StatusCode == http.StatusOK {
				return origin
			}
		}
		time.Sleep(120 * time.Millisecond)
	}
	t.Fatal("Touchstone API did not become ready")
	return ""
}

// The controller substitute is confined to the sandbox boundary. The agent
// and verifier requests still pass through the production evaluation runner.
type fixtureSandbox struct {
	mu       sync.Mutex
	attempts map[string]int
}

func (*fixtureSandbox) EnsureEnvironment(_ context.Context, spec sandbox.Spec) (sandbox.Environment, error) {
	return sandbox.EnvironmentFor(spec), nil
}

func (*fixtureSandbox) ReleaseEnvironment(_ context.Context, _ sandbox.Environment) error {
	return nil
}

func (f *fixtureSandbox) ExecuteEnvironment(_ context.Context, env sandbox.Environment, _ string, req sandbox.Request) (sandbox.Result, error) {
	switch req.Kind {
	case "agent":
		var input struct {
			Input map[string]string `json:"input"`
			Model string            `json:"model"`
		}
		if err := json.Unmarshal(req.Input, &input); err != nil || input.Input["prompt"] != "frozen" || input.Model != "test-model" {
			return sandbox.Result{}, errors.New("agent request did not retain the frozen input and model")
		}
		if env.Role != sandbox.Agent || len(req.Command) != 1 || len(req.ReadFiles) != 1 || req.ReadFiles[0] != "answer.txt" {
			return sandbox.Result{}, errors.New("agent received an unexpected sandbox request")
		}
		if req.Command[0] == "candidate" {
			f.mu.Lock()
			defer f.mu.Unlock()
			ordinal, known := f.attempts[env.OwnerID]
			if !known {
				ordinal = len(f.attempts)
				f.attempts[env.OwnerID] = ordinal
			}
			if ordinal != 1 {
				return sandbox.Result{ExitCode: 1, Error: "controlled failure"}, nil
			}
		}
		return sandbox.Result{Output: json.RawMessage(fmt.Sprintf(`{"agent":%q}`, req.Command[0])),
			Files: map[string][]byte{"answer.txt": []byte("declared answer"), "private.txt": []byte("undeclared file")}}, nil
	case "verifier":
		if env.Role != sandbox.Verifier || len(req.Files) != 1 || string(req.Files["answer.txt"]) != "declared answer" {
			return sandbox.Result{}, errors.New("private verifier must use a separate sandbox and receive only declared files")
		}
		var input struct {
			Actual map[string]string `json:"actual"`
		}
		if err := json.Unmarshal(req.Input, &input); err != nil {
			return sandbox.Result{}, err
		}
		score := 0
		if input.Actual["agent"] == "baseline" {
			score = 1
		}
		return sandbox.Result{Output: json.RawMessage(fmt.Sprintf(`{"scores":{"accuracy":%d}}`, score))}, nil
	default:
		return sandbox.Result{}, fmt.Errorf("unexpected runtime action %s", req.Kind)
	}
}
