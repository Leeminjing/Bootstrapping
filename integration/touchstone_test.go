package integration_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"bootstrapping/internal/catalog"
	"bootstrapping/internal/evaluation"
	"bootstrapping/internal/evidence"
)

func TestTouchstoneExperiment(t *testing.T) {
	projectEvidence := os.Getenv("BOOTSTRAPPING_COMPOSE_TEST") == "1"
	if !projectEvidence && os.Getenv("BOOTSTRAPPING_CONTROL_TEST") != "1" {
		t.Skip("set BOOTSTRAPPING_COMPOSE_TEST=1 or BOOTSTRAPPING_CONTROL_TEST=1 after starting the matching Compose services")
	}
	f := startTouchstone(t, projectEvidence)
	api := requestClient{t: t, origin: f.origin}
	const projects = "/api/v1/projects"
	api.do("GET", projects, nil, http.StatusUnauthorized, nil)
	api.token = loginEvaluator(t)
	var project, other catalog.Project
	api.do("POST", projects, map[string]string{"name": "Workflow smoke test"}, http.StatusCreated, &project)
	api.do("POST", projects, map[string]string{"name": "Separate smoke project"}, http.StatusCreated, &other)
	projectPath, otherPath := projects+"/"+project.ID, projects+"/"+other.ID
	var access []catalog.ProjectAccess
	api.do("GET", projectPath+"/access", nil, http.StatusOK, &access)
	if len(access) != 1 || access[0].Role != "manage" {
		t.Fatalf("project creator must have manage access: %+v", access)
	}
	api.do("GET", projects+"/another-project/datasets", nil, http.StatusForbidden, nil)

	verifier := catalog.Verifier{Ref: "check@1", Image: fixtureImage, Command: []string{"check"}, Private: true,
		Metrics: []catalog.Metric{{Name: "accuracy", Required: true}}, Artifacts: []string{"answer.txt"}}
	api.do("POST", projectPath+"/verifiers", verifier, http.StatusCreated, nil)
	task := catalog.Task{Ref: "task@1", Image: fixtureImage, Instruction: "Return the frozen input", VerifierRef: verifier.Ref}
	api.do("POST", projectPath+"/tasks", task, http.StatusCreated, nil)
	api.do("POST", otherPath+"/verifiers", verifier, http.StatusCreated, nil)
	api.do("POST", otherPath+"/tasks", task, http.StatusCreated, nil)
	candidate := catalog.AgentExecution{AgentID: "test-agent", Ref: "test-agent@candidate", Version: "candidate",
		Image: fixtureImage, Command: []string{"candidate"}}
	baseline := catalog.AgentExecution{AgentID: "test-agent", Ref: "test-agent@baseline", Version: "baseline",
		Image: fixtureImage, Command: []string{"baseline"}}
	api.do("POST", projectPath+"/agents", candidate, http.StatusCreated, nil)
	api.do("POST", projectPath+"/agents", baseline, http.StatusCreated, nil)

	const traceID = "source-trace"
	const observationID = "source-step"
	production := evidence.Trace{ID: traceID, Name: "Production sample", Observations: []evidence.Observation{
		{ID: observationID, Kind: "tool", Name: "Observed sample"},
	}}
	api.do("POST", projectPath+"/traces", production, http.StatusAccepted, nil)
	fixtureDataset := map[string]any{"name": "Frozen test prompts", "input_schema": map[string]string{"type": "object"},
		"output_schema": map[string]string{"type": "object"}}
	var dataset, otherDataset catalog.Dataset
	api.do("POST", projectPath+"/datasets", fixtureDataset, http.StatusCreated, &dataset)
	api.do("POST", otherPath+"/datasets", fixtureDataset, http.StatusCreated, &otherDataset)
	revision := catalog.DatasetItemRevision{Input: json.RawMessage(`{"prompt":"frozen"}`), ExpectedOutput: json.RawMessage(`{"answer":"example"}`),
		TaskRef: task.Ref, Source: &catalog.TraceSource{TraceID: traceID, ObservationID: observationID}}
	itemPath := projectPath + "/datasets/" + dataset.ID + "/items"
	var item catalog.DatasetItem
	api.do("POST", itemPath, revision, http.StatusCreated, &item)
	api.do("GET", otherPath+"/traces/"+traceID, nil, http.StatusNotFound, nil)
	api.do("POST", otherPath+"/datasets/"+otherDataset.ID+"/items", revision, http.StatusNotFound, nil)
	if item.Source == nil || *item.Source != *revision.Source || item.Verifier.Image != "" || len(item.Verifier.Command) != 0 {
		t.Fatalf("use case did not preserve source or exposed the private verifier: %+v", item)
	}

	experimentPath := projectPath + "/experiments"
	plan := evaluation.PlanInput{DatasetID: dataset.ID, ItemIDs: []string{item.ID}, Model: "test-model",
		Samples: 2, Concurrency: 1, MaxRetries: 1, TimeoutSeconds: 30}
	type submission struct {
		evaluation.PlanInput
		AgentRef       string `json:"agent_ref"`
		IdempotencyKey string `json:"idempotency_key"`
	}
	request := submission{PlanInput: plan, AgentRef: candidate.Ref, IdempotencyKey: "evaluate-candidate"}
	var submitted evaluation.Experiment
	api.do("POST", experimentPath, request, http.StatusAccepted, &submitted)
	if len(submitted.Plan.Items) != 1 || submitted.Plan.Items[0].RevisionID != item.RevisionID {
		t.Fatalf("experiment did not freeze the selected use case: %+v", submitted.Plan.Items)
	}
	revision.PreviousRevisionID = item.RevisionID
	revision.Input = json.RawMessage(`{"prompt":"edited after submission"}`)
	var updated catalog.DatasetItem
	api.do("PUT", itemPath+"/"+item.ID, revision, http.StatusOK, &updated)
	if updated.RevisionID == item.RevisionID {
		t.Fatal("updating the use case did not create a revision")
	}
	var repeated evaluation.Experiment
	api.do("POST", experimentPath, request, http.StatusAccepted, &repeated)
	if repeated.ID != submitted.ID || repeated.JobID != submitted.JobID {
		t.Fatalf("repeated request changed the experiment or job identity: %+v", repeated)
	}
	request.Model = "another-model"
	api.do("POST", experimentPath, request, http.StatusConflict, nil)
	plan.At = submitted.Plan.At
	var reference evaluation.Experiment
	api.do("POST", experimentPath, submission{PlanInput: plan, AgentRef: baseline.Ref, IdempotencyKey: "evaluate-baseline"}, http.StatusAccepted, &reference)
	api.do("GET", experimentPath+"/"+submitted.ID+"/archived", nil, http.StatusConflict, nil)

	f.startWorker(t)
	result := api.awaitArchive(experimentPath + "/" + submitted.ID + "/archived")
	if score := result.Scores["accuracy"]; score.Value == nil || *score.Value != 0 || score.Valid != 1 || score.Missing != 1 || score.Expected != 2 {
		t.Fatalf("formal aggregation lost zero or conflated missing with a score: %+v", score)
	}
	baselineResult := api.awaitArchive(experimentPath + "/" + reference.ID + "/archived")
	if score := baselineResult.Scores["accuracy"]; score.Value == nil || *score.Value != 1 || score.Valid != 2 || score.Missing != 0 {
		t.Fatalf("baseline did not archive both scores: %+v", score)
	}
	t.Run("analysis_projection", func(t *testing.T) {
		api.t = t
		if !projectEvidence {
			var progress evaluation.Experiment
			path := experimentPath + "/" + submitted.ID
			api.do("GET", path+"/progress", nil, http.StatusOK, &progress)
			if progress.State != "awaiting_analysis" || progress.AnalysisReady || progress.CompletedSamples != progress.TotalSamples {
				t.Fatalf("settled experiment did not report that projection is pending: %+v", progress)
			}
			api.do("GET", path+"/items/"+item.ID+"/evidence", nil, http.StatusServiceUnavailable, nil)
			t.Skip("enable BOOTSTRAPPING_COMPOSE_TEST=1 with a running ClickHouse to verify projection, SSE, comparisons, and evidence retrieval")
		}
		api.checkAnalysis(experimentPath, projectPath, otherPath, submitted, reference, item)
	})
}

func (api requestClient) checkAnalysis(experimentPath, projectPath, otherPath string, submitted, reference evaluation.Experiment, item catalog.DatasetItem) {
	api.t.Helper()
	api.awaitAnalysis(experimentPath + "/" + submitted.ID + "/events")
	api.awaitAnalysis(experimentPath + "/" + reference.ID + "/events")
	var resultEvidence evidence.TrialEvidence
	api.do("GET", experimentPath+"/"+submitted.ID+"/items/"+item.ID+"/evidence", nil, http.StatusOK, &resultEvidence)
	var valid *evidence.TrialResult
	trialByID := make(map[string]evidence.TrialResult)
	for i, trial := range resultEvidence.Trials {
		trialByID[trial.TrialID] = trial
		if trial.Status == "scored" {
			valid = &resultEvidence.Trials[i]
		}
	}
	if len(trialByID) != 4 || valid == nil || len(valid.Scores) != 1 || valid.Scores[0].Value != 0 {
		api.t.Fatalf("per-attempt evidence did not include the expected retries and zero: %+v", resultEvidence.Trials)
	}
	if previous := trialByID[valid.RetryOf]; previous.Status != "failed" || previous.Sample != valid.Sample {
		api.t.Fatalf("retry did not retain the failed attempt and sample: %+v", valid)
	}
	var trace evidence.Trace
	api.do("GET", projectPath+"/traces/"+resultEvidence.Item.TraceID, nil, http.StatusOK, &trace)
	if trace.ExperimentID != submitted.ID || trace.RevisionID != item.RevisionID || len(trace.Observations) < 5 {
		api.t.Fatalf("experiment trace did not show the frozen item and its attempts: %+v", trace)
	}
	path := projectPath + "/trials/" + valid.TrialID + "/artifacts/files/answer.txt"
	if data := api.do("GET", path, nil, http.StatusOK, nil); string(data) != "declared answer" {
		api.t.Fatalf("S3 artifact download returned %q", data)
	}
	api.do("GET", otherPath+"/trials/"+valid.TrialID+"/artifacts/files/answer.txt", nil, http.StatusNotFound, nil)
	var comparison evidence.Comparison
	api.do("GET", experimentPath+"/"+submitted.ID+"/compare?baseline="+url.QueryEscape(reference.ID), nil, http.StatusOK, &comparison)
	if !comparison.Comparable || len(comparison.Items) != 1 || comparison.Items[0].Deltas["accuracy"] != -1 {
		api.t.Fatalf("comparison used a different dataset revision or lost the zero result: %+v", comparison)
	}
}

type requestClient struct {
	t      *testing.T
	origin string
	token  string
}

func (c requestClient) request(method, path string, body any) *http.Response {
	c.t.Helper()
	var payload io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			c.t.Fatal(err)
		}
		payload = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(c.t.Context(), method, c.origin+path, payload)
	if err != nil {
		c.t.Fatal(err)
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := testHTTP.Do(req)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
	return res
}

func (c requestClient) do(method, path string, body any, status int, result any) []byte {
	c.t.Helper()
	res := c.request(method, path, body)
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	if res.StatusCode != status {
		c.t.Fatalf("%s %s returned %d, expected %d: %s", method, path, res.StatusCode, status, data)
	}
	if result != nil {
		if err := json.Unmarshal(data, result); err != nil {
			c.t.Fatalf("decode %s %s: %v", method, path, err)
		}
	}
	return data
}

func (c requestClient) awaitArchive(path string) evaluation.ArchivedResult {
	c.t.Helper()
	deadline := time.Now().Add(35 * time.Second)
	for time.Now().Before(deadline) {
		res := c.request("GET", path, nil)
		data, err := io.ReadAll(res.Body)
		_ = res.Body.Close()
		if err != nil {
			c.t.Fatal(err)
		}
		if res.StatusCode == http.StatusOK {
			var result evaluation.ArchivedResult
			if err := json.Unmarshal(data, &result); err != nil {
				c.t.Fatal(err)
			}
			return result
		}
		if res.StatusCode != http.StatusConflict {
			c.t.Fatalf("GET %s returned %d while awaiting archive: %s", path, res.StatusCode, data)
		}
		time.Sleep(125 * time.Millisecond)
	}
	c.t.Fatalf("no formal archive was available at %s", path)
	return evaluation.ArchivedResult{}
}

func (c requestClient) awaitAnalysis(path string) {
	c.t.Helper()
	res := c.request("GET", path, nil)
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "text/event-stream" {
		c.t.Fatalf("SSE status=%d content type=%q", res.StatusCode, res.Header.Get("Content-Type"))
	}
	data, err := io.ReadAll(res.Body)
	if err != nil {
		c.t.Fatalf("stream did not complete: %v (%s)", err, data)
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		payload, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		var experiment evaluation.Experiment
		if err := json.Unmarshal([]byte(payload), &experiment); err != nil {
			c.t.Fatal(err)
		}
		if experiment.AnalysisReady && experiment.State == "analyzable" && experiment.CompletedSamples == experiment.TotalSamples {
			return
		}
	}
	c.t.Fatalf("SSE did not report all samples settled and projected: %s", data)
}
