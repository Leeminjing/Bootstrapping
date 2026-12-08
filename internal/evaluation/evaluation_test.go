package evaluation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"bootstrapping/internal/catalog"
	"bootstrapping/internal/db"
	"bootstrapping/internal/db/dbtest"
	"bootstrapping/internal/domainerr"
	"bootstrapping/internal/evidence"
	"bootstrapping/internal/sandbox"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/testsuite"
)

func TestZeroAndMissingMetricsStayDistinct(t *testing.T) {
	maximum := 1.0
	verifier := catalog.Verifier{Ref: "v@1", Metrics: []catalog.Metric{
		{Name: "quality", Max: &maximum, Required: true}, {Name: "optional", Max: &maximum},
	}}
	for _, payload := range []string{
		`{"scores":{"quality":null,"optional":1}}`,
		`{"scores":{"quality":"not numeric","optional":1}}`,
		`{"scores":{"quality":2,"optional":1}}`,
	} {
		values, err := decodeVerification(json.RawMessage(payload))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = verifyScores(verifier, values); err == nil {
			t.Fatalf("invalid required metric should fail scoring: %s", payload)
		}
	}
	var scores []evidence.Score
	for _, payload := range []string{
		`{"scores":{"quality":0,"optional":null}}`,
		`{"scores":{"quality":0,"optional":"not numeric"}}`,
		`{"scores":{"quality":0,"optional":2}}`,
	} {
		values, err := decodeVerification(json.RawMessage(payload))
		if err != nil {
			t.Fatal(err)
		}
		scores, err = verifyScores(verifier, values)
		if err != nil || len(scores) != 1 || scores[0].Metric != "quality" || scores[0].Value != 0 {
			t.Fatalf("valid zero must survive invalid optional metric %s: %#v, %v", payload, scores, err)
		}
	}
	plan := FrozenPlan{PlanInput: PlanInput{Samples: 2}, Items: []FrozenItem{{ID: "A", Verifier: verifier}, {ID: "B", Verifier: verifier}}}
	result := aggregate(plan, map[string][]evidence.Score{"A": scores, "B": {{Metric: "quality", Value: 1}, {Metric: "quality", Value: 1}}})
	quality, optional := result.Scores["quality"], result.Scores["optional"]
	if quality.Value == nil || *quality.Value != 0.5 || quality.Valid != 3 || quality.Expected != 4 || quality.Missing != 1 {
		t.Fatalf("item-macro average or sample coverage incorrect: %+v", quality)
	}
	if optional.Value != nil || optional.Valid != 0 || optional.Missing != 4 {
		t.Fatalf("missing metric should have no reported value: %+v", optional)
	}
}

type privateTrialSandbox struct {
	environments []sandbox.Spec
	verifier     sandbox.Request
}

func (s *privateTrialSandbox) EnsureEnvironment(_ context.Context, spec sandbox.Spec) (sandbox.Environment, error) {
	s.environments = append(s.environments, spec)
	return sandbox.EnvironmentFor(spec), nil
}

func (s *privateTrialSandbox) ExecuteEnvironment(_ context.Context, _ sandbox.Environment, _ string, req sandbox.Request) (sandbox.Result, error) {
	if req.Kind == "agent" {
		// The broker has already unwrapped its protocol envelope. The output has
		// matching field names on purpose and is part of the evaluated domain.
		return sandbox.Result{
			Output: json.RawMessage(`{"output":"literal","observations":[]}`),
			Files:  map[string][]byte{"declared.txt": []byte("result"), "other.txt": []byte("unrelated")},
			Observations: []sandbox.Observation{
				{ID: "child", ParentID: "parent", Kind: "tool", Name: "emitted first"},
				{ID: "parent", Kind: "model", Name: "emitted at completion"},
			},
		}, nil
	}
	s.verifier = req
	return sandbox.Result{Output: json.RawMessage(`{"scores":{"quality":0}}`), Stderr: "private diagnostics"}, nil
}

func (*privateTrialSandbox) ReleaseEnvironment(context.Context, sandbox.Environment) error {
	return nil
}

func TestPrivateVerifierIsolationAndObservationParentage(t *testing.T) {
	const image = "registry/fixture@sha256:example"
	control := &privateTrialSandbox{}
	runner := NewSandboxRunner(control, nil)
	result, err := runner.ExecuteTrial(t.Context(), Execution{ProjectID: "P", TrialID: "T", Agent: catalog.AgentExecution{Image: image},
		Item: FrozenItem{Task: catalog.Task{Image: image}, Input: []byte("null"), ExpectedOutput: []byte("0"),
			Verifier: catalog.Verifier{Image: image, Private: true, Artifacts: []string{"declared.txt"}}},
		Timeout: time.Second, Deadline: time.Now().Add(time.Second)})
	if err != nil || result.Failure != "" {
		t.Fatalf("trial execution failed: %+v, %v", result, err)
	}
	if len(control.environments) != 2 || control.environments[1].Role != sandbox.Verifier {
		t.Fatalf("private verifier needs an independent environment: %+v", control.environments)
	}
	if len(control.verifier.Files) != 1 || string(control.verifier.Files["declared.txt"]) != "result" {
		t.Fatalf("only declared Agent files may be staged to Verifier: %+v", control.verifier.Files)
	}
	if string(result.Output) != `{"output":"literal","observations":[]}` || len(result.Artifacts) != 1 {
		t.Fatalf("domain output was unwrapped twice or private logs escaped: %+v", result)
	}
	steps := result.Observations
	if len(steps) != 4 || steps[1].ParentID != steps[2].ID {
		t.Fatalf("postorder child must keep its parent: %+v", steps)
	}
}

type lifecycleRunner struct {
	mu        sync.Mutex
	works     map[string]bool
	calls     map[string]int
	releases  map[string]int
	dropped   string
	onRelease func(context.Context, string, int) error
}

func (r *lifecycleRunner) ExecuteTrial(_ context.Context, test Execution) (RunResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls[test.TrialID]++
	if test.TrialID == r.dropped && r.calls[test.TrialID] == 1 {
		return RunResult{}, errors.New("worker response lost")
	}
	if string(test.Item.ExpectedOutput) != `"old"` {
		return RunResult{}, errors.New("experiment did not retain the frozen item revision")
	}
	if !r.works[test.TrialID] {
		return RunResult{Failure: "fixture verifier timed out", Retryable: true}, nil
	}
	return RunResult{Output: []byte(`{"ok":true}`), Scores: map[string]float64{"quality": 0, "optional": 2},
		Artifacts: []evidence.Artifact{{Key: "out/report.txt", Data: []byte("score evidence")}}}, nil
}

func (r *lifecycleRunner) ReleaseTrial(ctx context.Context, _, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.releases[id]++
	if r.onRelease != nil {
		return r.onRelease(ctx, id, r.releases[id])
	}
	return nil
}

type memoryBlobs struct {
	mu     sync.Mutex
	values map[string][]byte
}

func (b *memoryBlobs) Put(_ context.Context, project string, value []byte) (string, error) {
	digest := sha256.Sum256(value)
	id := "sha256:" + hex.EncodeToString(digest[:])
	b.mu.Lock()
	defer b.mu.Unlock()
	b.values[project+":"+id] = append([]byte(nil), value...)
	return id, nil
}

func (b *memoryBlobs) Get(_ context.Context, project, id string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	value, ok := b.values[project+":"+id]
	if !ok {
		return nil, domainerr.ErrNotFound
	}
	return append([]byte(nil), value...), nil
}

func TestPersistedJobLifecycle(t *testing.T) {
	ctx := t.Context()
	pool := integrationPool(t)
	blobs := &memoryBlobs{values: map[string][]byte{}}
	evidenceService := evidence.New(pool, blobs, nil)
	catalogService := catalog.New(pool, evidenceService, nil)
	project, err := catalogService.CreateProject(ctx, "maintainer", "touchstone")
	if err != nil {
		t.Fatal(err)
	}
	image := "registry.example/touchstone@sha256:" + strings.Repeat("a", 64)
	maximum := 1.0
	verifier, err := catalogService.PublishVerifier(ctx, project.ID, catalog.Verifier{
		Ref: "fixture@1", Image: image, Private: true,
		Metrics: []catalog.Metric{{Name: "quality", Required: true}, {Name: "optional", Max: &maximum}},
	})
	if err != nil {
		t.Fatal(err)
	}
	task, err := catalogService.PublishTask(ctx, project.ID, catalog.Task{Ref: "fixture@1", Image: image, VerifierRef: verifier.Ref, Instruction: "Fixture"})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := catalogService.RegisterAgent(ctx, project.ID, catalog.AgentExecution{AgentID: "fixture", Version: "1", Image: image})
	if err != nil {
		t.Fatal(err)
	}
	dataset, err := catalogService.CreateDataset(ctx, project.ID, "tests", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	item, err := catalogService.ReviseDatasetItem(ctx, project.ID, dataset.ID, "", catalog.DatasetItemRevision{
		TaskRef: task.Ref, Input: []byte(`"prompt"`), ExpectedOutput: []byte(`"old"`),
	})
	if err != nil {
		t.Fatal(err)
	}
	runner := &lifecycleRunner{calls: map[string]int{}, releases: map[string]int{}, works: map[string]bool{}}
	service := New(pool, catalogService, evidenceService, runner)
	plan, err := service.FreezeEvaluationPlan(ctx, project.ID, PlanInput{DatasetID: dataset.ID, Model: "test-model@1",
		Samples: 2, Concurrency: 2, MaxRetries: 1, TimeoutSeconds: 30})
	if err != nil {
		t.Fatal(err)
	}
	experiment, err := service.SubmitExperiment(ctx, project.ID, "initial", agent.Ref, plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.GetArchivedResult(ctx, project.ID, experiment.ID); !errors.Is(err, ErrPending) {
		t.Fatalf("queued experiment archive: %v", err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.SubmitExperimentTx(ctx, tx, project.ID, "rolled-back", agent.Ref, plan); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := service.GetSubmittedExperiment(ctx, project.ID, "rolled-back"); !errors.Is(err, domainerr.ErrNotFound) {
		t.Fatalf("caller rollback must remove job, experiment, items and trace together: %v", err)
	}
	_, err = catalogService.ReviseDatasetItem(ctx, project.ID, dataset.ID, item.ID, catalog.DatasetItemRevision{
		PreviousRevisionID: item.RevisionID, TaskRef: task.Ref, Input: []byte(`"prompt"`), ExpectedOutput: []byte(`"new"`),
	})
	if err != nil {
		t.Fatal(err)
	}
	repeat, err := service.SubmitExperiment(ctx, project.ID, "initial", agent.Ref, plan)
	if err != nil || repeat.ID != experiment.ID {
		t.Fatalf("idempotent repeated submission: %+v, %v", repeat, err)
	}
	job := jobRef{ProjectID: project.ID, JobID: experiment.JobID, ExperimentID: experiment.ID}
	first := makeTrial(job, item.ID, 0, 0, "")
	firstRetry := makeTrial(job, item.ID, 0, 1, first.ID)
	runner.dropped = first.ID
	runner.works[firstRetry.ID] = true
	runner.onRelease = func(ctx context.Context, id string, call int) error {
		if id != firstRetry.ID {
			return nil
		}
		var trialState, sampleState string
		var scored, archivedArtifact bool
		err := pool.QueryRow(ctx, `SELECT t.state,s.state,
			EXISTS (SELECT 1 FROM evidence_trial_scores WHERE trial_id=t.id AND metric='quality' AND value=0),
			EXISTS (SELECT 1 FROM evidence_artifacts WHERE trial_id=t.id AND artifact_key='out/report.txt')
			FROM evaluation_trials t JOIN evaluation_samples s USING(experiment_id,item_id,sample_no)
			WHERE t.id=$1`, id).Scan(&trialState, &sampleState, &scored, &archivedArtifact)
		if err != nil || trialState != "running" || sampleState != "pending" || !scored || !archivedArtifact {
			t.Errorf("while releasing scored trial: trial=%q sample=%q score archived=%t artifact archived=%t error=%v",
				trialState, sampleState, scored, archivedArtifact, err)
		}
		if call == 1 {
			return errors.New("fixture sandbox release interrupted")
		}
		return nil
	}
	runWorkflow(t, service, job)
	result, err := service.GetArchivedResult(ctx, project.ID, experiment.ID)
	if err != nil {
		t.Fatal(err)
	}
	quality := result.Scores["quality"]
	if quality.Value == nil || *quality.Value != 0 || quality.Expected != 2 || quality.Valid != 1 || quality.Missing != 1 {
		t.Fatalf("unexpected official result: %+v", result)
	}
	if optional := result.Scores["optional"]; optional.Value != nil || optional.Valid != 0 || optional.Missing != 2 {
		t.Fatalf("invalid optional metric must be archived as missing: %+v", optional)
	}
	if runner.calls[first.ID] != 2 || runner.calls[firstRetry.ID] != 1 || runner.releases[firstRetry.ID] != 2 || len(runner.releases) != 4 {
		t.Fatalf("technical retry, business retry or cleanup mismatch: %+v %+v", runner.calls, runner.releases)
	}
	baseline, err := service.FindComparableBaseline(ctx, project.ID, agent.Ref, plan, "quality", 0.5)
	if err != nil || baseline.ExperimentID != experiment.ID {
		t.Fatalf("formally archived result should be reusable before projection: %v %+v", err, baseline)
	}
	if _, err = service.FindComparableBaseline(ctx, project.ID, agent.Ref, plan, "quality", 0.75); !errors.Is(err, domainerr.ErrNotFound) {
		t.Fatalf("coverage check should reject this baseline: %v", err)
	}
	progress, err := service.GetExperimentProgress(ctx, project.ID, experiment.ID)
	if err != nil || progress.AnalysisReady || progress.CompletedSamples != 2 || progress.State != "awaiting_analysis" {
		t.Fatalf("unexpected pending analysis state: %+v, %v", progress, err)
	}
	pending, err := service.SubmitExperiment(ctx, project.ID, "cancelled", agent.Ref, plan)
	if err != nil {
		t.Fatal(err)
	}
	pendingJob := jobRef{ProjectID: project.ID, ExperimentID: pending.ID, JobID: pending.JobID}
	if _, err := service.beginJob(ctx, pendingJob); err != nil {
		t.Fatal(err)
	}
	window, err := service.queueWindow(ctx, pendingJob, 0, 1)
	if err != nil || len(window.Trials) != 1 {
		t.Fatalf("prepare active sample: %+v, %v", window, err)
	}
	if _, err := service.claimTrial(ctx, window.Trials[0]); err != nil {
		t.Fatal(err)
	}
	if err := service.CancelJob(ctx, project.ID, pending.ID); err != nil {
		t.Fatal(err)
	}
	runWorkflow(t, service, pendingJob)
	cancelled, err := service.GetArchivedResult(ctx, project.ID, pending.ID)
	if err != nil || !cancelled.Cancelled || cancelled.Scores["quality"].Missing != 2 || runner.releases[window.Trials[0].ID] != 1 {
		t.Fatalf("unexpected cancellation settlement: %+v, %v", cancelled, err)
	}

	archived, err := service.SubmitExperiment(ctx, project.ID, "cancel-after-archive", agent.Ref, plan)
	if err != nil {
		t.Fatal(err)
	}
	archivedJob := jobRef{ProjectID: project.ID, ExperimentID: archived.ID, JobID: archived.JobID}
	if _, err := service.beginJob(ctx, archivedJob); err != nil {
		t.Fatal(err)
	}
	window, err = service.queueWindow(ctx, archivedJob, 0, 1)
	if err != nil || len(window.Trials) != 1 {
		t.Fatalf("prepare sample to archive before cancellation: %+v, %v", window, err)
	}
	scoredTrial := window.Trials[0]
	runner.works[scoredTrial.ID] = true
	lease, err := service.claimTrial(ctx, scoredTrial)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.executeClaimedTrial(ctx, scoredTrial, lease); err != nil {
		t.Fatal(err)
	}
	if err := service.CancelJob(ctx, project.ID, archived.ID); err != nil {
		t.Fatal(err)
	}
	runWorkflow(t, service, archivedJob)
	cancelled, err = service.GetArchivedResult(ctx, project.ID, archived.ID)
	quality = cancelled.Scores["quality"]
	if err != nil || !cancelled.Cancelled || quality.Value == nil || *quality.Value != 0 ||
		quality.Valid != 1 || quality.Missing != 1 || runner.releases[scoredTrial.ID] != 1 {
		t.Fatalf("cancellation lost an archived score or failed to clean up: %+v, %v", cancelled, err)
	}
}

func runWorkflow(t *testing.T, service *Service, ref jobRef) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetTestTimeout(20 * time.Second)
	service.RegisterWorker(env)
	env.ExecuteWorkflow(jobWorkflowName, ref, int64(0))
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

func integrationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("BOOTSTRAPPING_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set BOOTSTRAPPING_TEST_POSTGRES_DSN to run PostgreSQL integration checks")
	}
	ctx := t.Context()
	pool := dbtest.Open(t, ctx, dsn, "evaluation")
	if err := db.Migrate(ctx, pool, false); err != nil {
		t.Fatal(err)
	}
	return pool
}
