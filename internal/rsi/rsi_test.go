package rsi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"bootstrapping/internal/catalog"
	"bootstrapping/internal/db"
	"bootstrapping/internal/db/dbtest"
	"bootstrapping/internal/domainerr"
	"bootstrapping/internal/evaluation"
	"bootstrapping/internal/httpapi"
	"bootstrapping/internal/modelgateway"
	"bootstrapping/internal/sandbox"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestSelectCandidatePreservesZeroCoverageAndFrozenOrder(t *testing.T) {
	ref := fixtureScore("reference", 0, 4)
	missing := fixtureScore("missing", 100, 2)
	critical := fixtureScore("critical", 8, 4)
	critical.Items["critical"]["quality"] = evaluation.MetricResult{Valid: 0, Expected: 4}
	first := fixtureScore("first", 3, 3)
	second := fixtureScore("second", 3, 4)
	rules := Acceptance{
		Metric: "quality", Direction: "maximize", MinimumCoverage: .75,
		MinimumImprovement: 2, CriticalItems: map[string]float64{"critical": 1},
	}
	proposals := []candidateResult{{"missing", missing}, {"critical", critical}, {"first", first}, {"second", second}}
	if got := SelectCandidate(rules, ref, proposals); got.VersionID != "first" {
		t.Fatalf("choose the first tied candidate after filtering insufficient evidence: %+v", got)
	}
	ref.Scores["quality"] = evaluation.MetricResult{Expected: 4}
	if got := SelectCandidate(rules, ref, proposals); got.VersionID != "" {
		t.Fatalf("a missing baseline cannot authorize adoption: %+v", got)
	}
	lower := fixtureScore("lower", -2, 4)
	rules.Direction = "minimize"
	rules.CriticalItems["critical"] = -1
	if got := SelectCandidate(rules, fixtureScore("reference", 0, 4), []candidateResult{{"lower", lower}}); got.VersionID != "lower" {
		t.Fatalf("minimize must apply both gain and critical item direction: %+v", got)
	}
}

func TestBundleScopeRejectsChangesAndDeletionOutsideAuthorizedPaths(t *testing.T) {
	prior := map[string][]byte{"src/main.py": []byte("1"), "private.md": []byte("keep")}
	allowed := []string{"src"}
	if err := validateScope(prior, map[string][]byte{"src/new.py": []byte("2"), "private.md": []byte("keep")}, allowed); err != nil {
		t.Fatalf("move within granted subtree: %v", err)
	}
	for _, changed := range []map[string][]byte{
		{"src/main.py": []byte("1")},
		{"src/main.py": []byte("1"), "private.md": []byte("changed")},
		{"src/main.py": []byte("1"), "private.md": []byte("keep"), "src/../private-2": []byte("new")},
	} {
		if err := validateScope(prior, changed, allowed); err == nil {
			t.Errorf("scope accepted %+v", changed)
		}
	}
}

func TestRSIBuildAdoptAndRollbackWithPostgres(t *testing.T) {
	service, project, evaluator, runtime := fixtureService(t)
	ctx := t.Context()
	seed := ImportInput{
		Image: "registry.example/harness@sha256:" + strings.Repeat("a", 64), Command: []string{"python", "main.py"},
		Files: map[string][]byte{"main.py": []byte("print(0)")}, IdempotencyKey: "initial",
	}
	reference, err := service.ImportInitialVersion(ctx, project, "agent", seed)
	if err != nil {
		t.Fatal(err)
	}
	if repeat, err := service.ImportInitialVersion(ctx, project, "agent", seed); err != nil || repeat.ID != reference.ID {
		t.Fatalf("duplicate initial import: %+v, %v", repeat, err)
	}
	seed.Files["main.py"] = []byte("different")
	if _, err := service.ImportInitialVersion(ctx, project, "agent", seed); !errors.Is(err, domainerr.ErrConflict) {
		t.Fatalf("same import key with different data: %v", err)
	}
	input := fixtureStart("primary")
	first, err := service.StartOptimizationRun(ctx, project, input)
	if err != nil {
		t.Fatal(err)
	}
	if repeated, err := service.StartOptimizationRun(ctx, project, input); err != nil || repeated.ID != first.ID {
		t.Fatalf("same run key must reuse frozen run: %+v, %v", repeated, err)
	}
	input.IdempotencyKey = "concurrent"
	second, err := service.StartOptimizationRun(ctx, project, input)
	if err != nil {
		t.Fatal(err)
	}
	evaluator.baseline = fixtureScore("existing-baseline", 0, 4)
	evaluator.baseline.Items["PRIVATE_CASE_IDENTIFIER"] = evaluator.baseline.Items["critical"]
	for _, run := range []Run{first, second} {
		key := runKey{Project: project, ID: run.ID}
		if err := service.GenerateChangeProposals(ctx, key); err != nil {
			t.Fatal(err)
		}
		prompt := service.optimizer.(*fixtureOptimizer).lastProposalPrompt
		if strings.Contains(prompt, "PRIVATE_CASE_IDENTIFIER") || !strings.Contains(prompt, `"score":0`) || !strings.Contains(prompt, `"valid_samples":4`) {
			t.Fatalf("optimizer prompt should contain aggregate evidence only: %s", prompt)
		}
		proposals, err := loadProposals(ctx, service.db, key)
		if err != nil || len(proposals) != 1 {
			t.Fatalf("generated proposals = %+v, error %v", proposals, err)
		}
		if err := service.BuildProposal(ctx, key, proposals[0]); err != nil {
			t.Fatal(err)
		}
		session, err := service.GetOptimizationSession(ctx, project, proposals[0].SessionID, 0, 10)
		if err != nil || session.State != "sealed" || len(session.Cells) != 2 ||
			session.Cells[0].State != "failed" || session.Cells[1].State != "succeeded" ||
			session.Cells[0].CheckpointRef == nil || session.Cells[1].CheckpointRef == nil ||
			session.Cells[0].TranscriptRef == nil || session.Cells[1].TranscriptRef == nil {
			t.Fatalf("persistent Cell diagnostics: %+v, %v", session, err)
		}
		transcript, err := service.blobs.Get(ctx, project, *session.Cells[0].TranscriptRef)
		if err != nil || !strings.Contains(string(transcript), "PRIVATE_RUNTIME_DIAGNOSTIC") {
			t.Fatalf("complete recoverable failure transcript must remain archived: %s, %v", transcript, err)
		}
		if service.optimizer.(*fixtureOptimizer).leakedDiagnostics {
			t.Fatal("optimizer received private raw execution logs or exception details")
		}
		if runtime.opened[session.EnvironmentID] != 1 || runtime.released[session.EnvironmentID] != 1 {
			t.Fatalf("environment should open/release once: %+v", session)
		}
		if err := service.submitEvaluations(ctx, key); err != nil {
			t.Fatal(err)
		}
	}
	config := service.db.Config()
	config.MaxConns = 2
	parallel, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(parallel.Close)
	service.db = parallel
	var race sync.WaitGroup
	failures := make(chan error, 2)
	for _, run := range []Run{first, second} {
		race.Go(func() {
			done, err := service.compareAndCommit(ctx, runKey{Project: project, ID: run.ID})
			if err == nil && !done {
				err = errors.New("a formally archived result did not finish the run")
			}
			failures <- err
		})
	}
	race.Wait()
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	var adopter Run
	for _, id := range []string{first.ID, second.ID} {
		run, err := service.GetOptimizationRun(ctx, project, id)
		if err != nil || run.State != "completed" || run.Decision == nil || len(run.Decision.ExperimentIDs) != 2 ||
			len(run.Experiments) != 2 || run.Experiments[0].CreatedByRun {
			t.Fatalf("completed run lacks comparison evidence: %+v, %v", run, err)
		}
		if run.Decision.Action == "adopt" {
			if adopter.ID != "" {
				t.Fatal("both optimizations replaced one frozen reference")
			}
			adopter = run
		}
	}
	if adopter.ID == "" {
		t.Fatal("no candidate adopted")
	}
	adopted, files, err := service.ResolveAgentVersion(ctx, project, "agent", adopter.Decision.AfterVersionID)
	if err != nil || string(files["main.py"]) != "print(42)" || adopted.Parent == nil || *adopted.Parent != reference.ID {
		t.Fatalf("invalid sealed output: %+v, %s, %v", adopted, files["main.py"], err)
	}
	rollback := RollbackInput{ExpectedVersion: adopted.ID, TargetVersion: reference.ID, Reason: "restore prior harness", IdempotencyKey: "rollback"}
	decision, err := service.RollbackAgentVersion(ctx, project, "agent", rollback)
	if err != nil || decision.Action != "rollback" || decision.AfterVersionID != reference.ID {
		t.Fatalf("rollback result: %+v, %v", decision, err)
	}
	if again, err := service.RollbackAgentVersion(ctx, project, "agent", rollback); err != nil || again.ID != decision.ID {
		t.Fatalf("replayed rollback: %+v, %v", again, err)
	}
	rollback.IdempotencyKey = "stale-rollback"
	if _, err := service.RollbackAgentVersion(ctx, project, "agent", rollback); !errors.Is(err, domainerr.ErrConflict) {
		t.Fatalf("stale rollback should conflict: %v", err)
	}
}

func TestRSICancelWaitsForOwnedExperimentsAndPreservesSharedEvidence(t *testing.T) {
	service, project, evaluator, _ := fixtureService(t)
	ctx := t.Context()
	reference, err := service.ImportInitialVersion(ctx, project, "agent", ImportInput{
		Image: "registry.example/harness@sha256:" + strings.Repeat("a", 64),
		Files: map[string][]byte{"main.py": []byte("pass")}, IdempotencyKey: "initial",
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.StartOptimizationRun(ctx, project, fixtureStart("cancel"))
	if err != nil {
		t.Fatal(err)
	}
	key := runKey{Project: project, ID: run.ID}
	if err := service.GenerateChangeProposals(ctx, key); err != nil {
		t.Fatal(err)
	}
	proposals, err := loadProposals(ctx, service.db, key)
	if err != nil || len(proposals) != 1 {
		t.Fatalf("expected one proposal: %+v %v", proposals, err)
	}
	if err := service.BuildProposal(ctx, key, proposals[0]); err != nil {
		t.Fatal(err)
	}
	evaluator.pending = true
	if err := service.submitEvaluations(ctx, key); err != nil {
		t.Fatal(err)
	}
	status, err := service.GetOptimizationRun(ctx, project, run.ID)
	if err != nil || len(status.Experiments) != 2 {
		t.Fatalf("run must own baseline and candidate experiments: %+v, %v", status, err)
	}
	sharedRun, err := service.StartOptimizationRun(ctx, project, fixtureStart("shared-consumer"))
	if err != nil {
		t.Fatal(err)
	}
	baseline, candidate := status.Experiments[0], status.Experiments[1]
	if _, err := service.db.Exec(ctx, `INSERT INTO rsi_experiments(project_id,run_id,role,version_id,experiment_id,submit_key,created_by_run)
		VALUES($1,$2,'baseline',$3,$4,'shared-test',false)`, project, sharedRun.ID, reference.ID, *baseline.ID); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	service.RegisterRoutes(mux)
	handler := httpapi.Authenticate(mux, func(_ context.Context, token string) (string, error) { return token, nil },
		func(_ context.Context, subject, id, _ string) error {
			if subject != "owner" || id != project {
				return domainerr.ErrForbidden
			}
			return nil
		})
	path := "/api/v1/projects/" + project + "/optimizations/" + run.ID + "/cancel"
	request := httptest.NewRequest(http.MethodPost, path, nil)
	request.Header.Set("Authorization", "Bearer outside")
	denied := httptest.NewRecorder()
	handler.ServeHTTP(denied, request)
	if denied.Code != http.StatusForbidden {
		t.Fatalf("cross-project cancellation accepted: %d", denied.Code)
	}
	request.Header.Set("Authorization", "Bearer owner")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("cancel status %d: %s", response.Code, response.Body)
	}
	if err := service.finishCancellation(ctx, key); !errors.Is(err, errCancellationPending) {
		t.Fatalf("cancellation must await owned job settlement: %v", err)
	}
	if evaluator.cancelled[*baseline.ID] || !evaluator.cancelled[*candidate.ID] {
		t.Fatal("cancellation touched a shared job or failed to cancel the owned candidate")
	}
	evaluator.results[*candidate.ID] = evaluation.ArchivedResult{ExperimentID: *candidate.ID, Cancelled: true}
	if err := service.finishCancellation(ctx, key); err != nil {
		t.Fatal(err)
	}
	finished, err := service.GetOptimizationRun(ctx, project, run.ID)
	if err != nil || finished.State != "cancelled" || finished.Decision == nil ||
		finished.Decision.Action != "retain" || finished.Decision.AfterVersionID != reference.ID {
		t.Fatalf("cancelled optimization changed its reference or lost its decision: %+v, %v", finished, err)
	}
}

func fixtureStart(key string) StartInput {
	return StartInput{
		AgentID: "agent", OptimizerRef: "optimizer-rev-1", IdempotencyKey: key,
		Experiment: evaluation.PlanInput{DatasetID: "dataset", Model: "target-v1", Samples: 4, ModelOptions: json.RawMessage(`{"temperature":1e-2}`)},
		Budget:     Budget{Proposals: 1, Cells: 4, BuildSeconds: 60, ModelTokens: 5000},
		Acceptance: Acceptance{Metric: "quality", Direction: "maximize", MinimumCoverage: 1, MinimumImprovement: 1},
	}
}

func fixtureScore(id string, value float64, valid int) evaluation.ArchivedResult {
	score := evaluation.MetricResult{Value: &value, Valid: valid, Expected: 4, Missing: 4 - valid}
	return evaluation.ArchivedResult{ExperimentID: id, Scores: map[string]evaluation.MetricResult{"quality": score},
		Items: map[string]map[string]evaluation.MetricResult{"critical": {"quality": score}}}
}

func fixtureService(t *testing.T) (*Service, string, *fixtureEvaluator, *fixtureBuildRuntime) {
	t.Helper()
	dsn := os.Getenv("BOOTSTRAPPING_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set BOOTSTRAPPING_TEST_POSTGRES_DSN to run PostgreSQL integration checks")
	}
	ctx := t.Context()
	pool := dbtest.Open(t, ctx, dsn, "rsi", func(cfg *pgxpool.Config) {
		cfg.MaxConns, cfg.MinConns = 1, 0
	})
	if err := db.Migrate(ctx, pool, true); err != nil {
		t.Fatal(err)
	}
	agents := catalog.New(pool, nil, nil)
	project, err := agents.CreateProject(ctx, "owner", "RSI integration")
	if err != nil {
		t.Fatal(err)
	}
	evaluator := &fixtureEvaluator{results: map[string]evaluation.ArchivedResult{}, cancelled: map[string]bool{}}
	runtime := &fixtureBuildRuntime{db: pool, files: map[string]map[string][]byte{}, opened: map[string]int{}, released: map[string]int{}}
	return New(pool, evaluator, agents, &fixtureBlobStore{}, runtime, &fixtureOptimizer{}, nil, "rsi-tests"), project.ID, evaluator, runtime
}

type fixtureBlobStore struct{ data sync.Map }

func (s *fixtureBlobStore) Put(_ context.Context, project string, data []byte) (string, error) {
	sum := sha256.Sum256(data)
	digest := "sha256:" + hex.EncodeToString(sum[:])
	s.data.Store(project+digest, data)
	return digest, nil
}

func (s *fixtureBlobStore) Get(_ context.Context, project, digest string) ([]byte, error) {
	found, ok := s.data.Load(project + digest)
	if !ok {
		return nil, domainerr.ErrNotFound
	}
	return found.([]byte), nil
}

type fixtureBuildRuntime struct {
	db       *pgxpool.Pool
	files    map[string]map[string][]byte
	opened   map[string]int
	released map[string]int
}

func (f *fixtureBuildRuntime) EnsureEnvironment(ctx context.Context, spec sandbox.Spec) (sandbox.Environment, error) {
	env := sandbox.EnvironmentFor(spec)
	f.opened[env.ID]++
	return env, f.db.Ping(ctx)
}

func (f *fixtureBuildRuntime) ExecuteEnvironment(ctx context.Context, env sandbox.Environment, _ string, req sandbox.Request) (sandbox.Result, error) {
	if err := f.db.Ping(ctx); err != nil {
		return sandbox.Result{}, err
	}
	switch req.Kind {
	case "files":
		f.files[env.ID] = req.Files
		return sandbox.Result{}, nil
	case "cell":
		if req.CellNo == 1 {
			return sandbox.Result{Error: "ValueError: PRIVATE_RUNTIME_DIAGNOSTIC", Stderr: "PRIVATE_RUNTIME_DIAGNOSTIC", Recoverable: true, ExitCode: 1}, nil
		}
		f.files[env.ID]["main.py"] = []byte("print(42)")
		return sandbox.Result{Stdout: "fixed"}, nil
	case "snapshot":
		return sandbox.Result{Files: f.files[env.ID]}, nil
	default:
		return sandbox.Result{}, errors.New("unexpected request")
	}
}

func (f *fixtureBuildRuntime) ReleaseEnvironment(ctx context.Context, env sandbox.Environment) error {
	f.released[env.ID]++
	return f.db.Ping(ctx)
}

type fixtureOptimizer struct {
	lastProposalPrompt string
	leakedDiagnostics  bool
}

func (f *fixtureOptimizer) Complete(_ context.Context, _ string, messages []modelgateway.Message, _ int) (modelgateway.Completion, error) {
	f.leakedDiagnostics = f.leakedDiagnostics || strings.Contains(messages[1].Content, "PRIVATE_RUNTIME_DIAGNOSTIC")
	var content string
	switch {
	case messages[0].Content == proposalPrompt:
		f.lastProposalPrompt = messages[1].Content
		content = `{"proposals":[{"title":"augment response","rationale":"use prior data","allowed_paths":["main.py"]}]}`
	case strings.Contains(messages[1].Content, `"state":"failed"`):
		content = `{"code":"open('main.py','w').write('print(42)')","done":false}`
	case strings.Contains(messages[1].Content, `"state":"succeeded"`):
		content = `{"code":"","done":true}`
	default:
		content = `{"code":"value = 42\nraise ValueError('repair')","done":false}`
	}
	return modelgateway.Completion{Content: content, TotalTokens: 30}, nil
}

type fixtureEvaluator struct {
	results   map[string]evaluation.ArchivedResult
	baseline  evaluation.ArchivedResult
	pending   bool
	cancelled map[string]bool
}

func (*fixtureEvaluator) FreezeEvaluationPlan(_ context.Context, _ string, input evaluation.PlanInput) (evaluation.FrozenPlan, error) {
	return evaluation.FrozenPlan{PlanInput: input, Fingerprint: "frozen", Items: []evaluation.FrozenItem{{ID: "critical"}}}, nil
}

func (f *fixtureEvaluator) SubmitExperimentTx(_ context.Context, _ pgx.Tx, _, key, ref string, plan evaluation.FrozenPlan) (evaluation.Experiment, error) {
	id := "exp-" + key
	if !f.pending {
		f.results[id] = fixtureScore(id, 5, 4)
	}
	return evaluation.Experiment{ID: id, AgentRef: ref, Plan: plan}, nil
}

func (f *fixtureEvaluator) FindComparableBaseline(context.Context, string, string, evaluation.FrozenPlan, string, float64) (evaluation.ArchivedResult, error) {
	if f.baseline.ExperimentID == "" {
		return evaluation.ArchivedResult{}, domainerr.ErrNotFound
	}
	return f.baseline, nil
}

func (f *fixtureEvaluator) GetArchivedResult(_ context.Context, _, id string) (evaluation.ArchivedResult, error) {
	if id == f.baseline.ExperimentID {
		return f.baseline, nil
	}
	if value, ok := f.results[id]; ok {
		return value, nil
	}
	return evaluation.ArchivedResult{}, evaluation.ErrPending
}

func (f *fixtureEvaluator) CancelJob(_ context.Context, _, id string) error {
	f.cancelled[id] = true
	return nil
}
