package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"bootstrapping/internal/catalog"
	"bootstrapping/internal/domainerr"
	"bootstrapping/internal/evaluation"
	"bootstrapping/internal/evidence"
	"bootstrapping/internal/sandbox"
)

func TestTemporalJobDispatchAndArchive(t *testing.T) {
	if os.Getenv("BOOTSTRAPPING_TEMPORAL_TEST") != "1" {
		t.Skip("set BOOTSTRAPPING_TEMPORAL_TEST=1 after starting Compose postgres and temporal")
	}
	pool, _, queue := openFixturePostgres(t)
	blobs := new(memoryEvidence)
	store := evidence.New(pool, blobs, nil)
	catalogService := catalog.New(pool, store, nil)
	control := &interruptedSandbox{fixtureSandbox: fixtureSandbox{attempts: map[string]int{}}}
	service := evaluation.New(pool, catalogService, store, evaluation.NewSandboxRunner(control, blobs))
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()

	project, err := catalogService.CreateProject(ctx, "workflow-test", "Durable workflow test")
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := catalogService.PublishVerifier(ctx, project.ID, catalog.Verifier{Ref: "check@1", Image: fixtureImage,
		Private: true, Command: []string{"check"}, Metrics: []catalog.Metric{{Name: "accuracy", Required: true}}, Artifacts: []string{"answer.txt"}})
	if err != nil {
		t.Fatal(err)
	}
	task, err := catalogService.PublishTask(ctx, project.ID, catalog.Task{Ref: "task@1", Image: fixtureImage, VerifierRef: verifier.Ref})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := catalogService.RegisterAgent(ctx, project.ID, catalog.AgentExecution{AgentID: "fixture", Version: "1", Image: fixtureImage,
		Command: []string{"candidate"}})
	if err != nil {
		t.Fatal(err)
	}
	dataset, err := catalogService.CreateDataset(ctx, project.ID, "Workflow test dataset", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalogService.ReviseDatasetItem(ctx, project.ID, dataset.ID, "", catalog.DatasetItemRevision{
		TaskRef: task.Ref, Input: json.RawMessage(`{"prompt":"frozen"}`), ExpectedOutput: json.RawMessage(`{"answer":"example"}`),
	}); err != nil {
		t.Fatal(err)
	}
	plan, err := service.FreezeEvaluationPlan(ctx, project.ID, evaluation.PlanInput{DatasetID: dataset.ID, Model: "test-model",
		Samples: 2, Concurrency: 1, MaxRetries: 1, TimeoutSeconds: 20})
	if err != nil {
		t.Fatal(err)
	}
	experiment, err := service.SubmitExperiment(ctx, project.ID, "workflow-acceptance", agent.Ref, plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.GetArchivedResult(ctx, project.ID, experiment.ID); !errors.Is(err, evaluation.ErrPending) {
		t.Fatalf("expected a durable queued experiment before starting the dispatcher: %v", err)
	}

	connection := (touchstoneFixture{queue: queue, service: service}).startWorker(t)
	t.Cleanup(func() {
		if t.Failed() {
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			_ = connection.TerminateWorkflow(ctx, experiment.JobID, "", "integration test failed")
		}
	})
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		var started bool
		if err := pool.QueryRow(ctx, `SELECT workflow_started FROM evaluation_jobs WHERE id=$1`, experiment.JobID).Scan(&started); err != nil {
			t.Fatalf("inspect durable workflow registration: %v", err)
		}
		if started {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("dispatcher failed to start Temporal workflow %s: %v", experiment.JobID, ctx.Err())
		case <-ticker.C:
		}
	}
	if err := connection.GetWorkflow(ctx, experiment.JobID, "").Get(ctx, nil); err != nil {
		t.Fatalf("real Temporal workflow %s did not finish: %v", experiment.JobID, err)
	}
	result, err := service.GetArchivedResult(ctx, project.ID, experiment.ID)
	if err != nil {
		t.Fatal(err)
	}
	if score := result.Scores["accuracy"]; score.Value == nil || *score.Value != 0 || score.Valid != 1 || score.Missing != 1 || score.Expected != 2 {
		t.Fatalf("incorrect formal scores after retry and exhaustion: %+v", score)
	}
	var attempts, retries, activityReclaims, cleaned int
	if err := pool.QueryRow(ctx, `SELECT count(*), count(retry_of), count(*) FILTER (WHERE generation > 1),
		count(*) FILTER (WHERE cleaned_up) FROM evaluation_trials WHERE experiment_id=$1`, experiment.ID).
		Scan(&attempts, &retries, &activityReclaims, &cleaned); err != nil {
		t.Fatal(err)
	}
	if attempts != 4 || retries != 2 || activityReclaims != 1 || cleaned != 4 {
		t.Fatalf("unexpected persisted execution: attempts=%d business retries=%d activity reclaims=%d cleaned=%d", attempts, retries, activityReclaims, cleaned)
	}
	baseline, err := service.FindComparableBaseline(ctx, project.ID, agent.Ref, plan, "accuracy", 0.5)
	if err != nil || baseline.ExperimentID != experiment.ID {
		t.Fatalf("the formal archive should be a baseline before projection: %+v %v", baseline, err)
	}
}

type interruptedSandbox struct {
	fixtureSandbox
	interrupted atomic.Bool
}

func (s *interruptedSandbox) ExecuteEnvironment(ctx context.Context, env sandbox.Environment, key string, req sandbox.Request) (sandbox.Result, error) {
	if req.Kind == "agent" && s.interrupted.CompareAndSwap(false, true) {
		return sandbox.Result{}, errors.New("controlled sandbox transport interruption")
	}
	return s.fixtureSandbox.ExecuteEnvironment(ctx, env, key, req)
}

type memoryEvidence struct{ values sync.Map }

func (m *memoryEvidence) Put(_ context.Context, project string, data []byte) (string, error) {
	sum := sha256.Sum256(data)
	digest := "sha256:" + hex.EncodeToString(sum[:])
	m.values.Store([2]string{project, digest}, bytes.Clone(data))
	return digest, nil
}

func (m *memoryEvidence) Get(_ context.Context, project, digest string) ([]byte, error) {
	value, ok := m.values.Load([2]string{project, digest})
	if !ok {
		return nil, domainerr.ErrNotFound
	}
	return bytes.Clone(value.([]byte)), nil
}
