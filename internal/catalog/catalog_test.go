package catalog_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"bootstrapping/internal/catalog"
	"bootstrapping/internal/db"
	"bootstrapping/internal/db/dbtest"
	"bootstrapping/internal/domainerr"
	"bootstrapping/internal/httpapi"
)

type fixtureSource struct{ project string }

func (f *fixtureSource) ValidateSource(_ context.Context, projectID, traceID, observationID string) error {
	if projectID == f.project && traceID == "production" && observationID == "tool-call" {
		return nil
	}
	return domainerr.ErrNotFound
}

func fixtureCatalog(t *testing.T) (http.Handler, *fixtureSource) {
	t.Helper()
	dsn := os.Getenv("BOOTSTRAPPING_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set BOOTSTRAPPING_TEST_POSTGRES_DSN to run PostgreSQL integration checks")
	}
	ctx := t.Context()
	pool := dbtest.Open(t, ctx, dsn, "catalog")
	if err := db.Migrate(ctx, pool, false); err != nil {
		t.Fatal(err)
	}

	source := new(fixtureSource)
	s := catalog.New(pool, source, func(_ string, image string) error {
		if strings.HasPrefix(image, "registry.example/other-project/") {
			return domainerr.ErrForbidden
		}
		return nil
	})
	mux := http.NewServeMux()
	s.RegisterRoutes(mux)
	handler := httpapi.Authenticate(mux, func(_ context.Context, token string) (string, error) {
		return token, nil
	}, s.RequireProjectAccess)
	return handler, source
}

func request(h http.Handler, subject, method, target string, body any) *httptest.ResponseRecorder {
	var data []byte
	if body != nil {
		data, _ = json.Marshal(body)
	}
	req := httptest.NewRequest(method, target, bytes.NewReader(data))
	req.Header.Set("Authorization", "Bearer "+subject)
	got := httptest.NewRecorder()
	h.ServeHTTP(got, req)
	return got
}

func expect(t *testing.T, got *httptest.ResponseRecorder, status int, result any) {
	t.Helper()
	if got.Code != status {
		t.Fatalf("status = %d, want %d: %s", got.Code, status, got.Body)
	}
	if result != nil {
		if err := json.Unmarshal(got.Body.Bytes(), result); err != nil {
			t.Fatal(err)
		}
	}
}

func createProject(t *testing.T, h http.Handler, subject, name string) catalog.Project {
	t.Helper()
	var project catalog.Project
	expect(t, request(h, subject, http.MethodPost, "/api/v1/projects", map[string]string{"name": name}), 201, &project)
	return project
}

func TestProjectAccessIsolation(t *testing.T) {
	h, _ := fixtureCatalog(t)
	project := createProject(t, h, "owner", "access")
	base := "/api/v1/projects/" + project.ID
	if project.Role != "manage" {
		t.Fatalf("initial role = %q", project.Role)
	}
	expect(t, request(h, "reader", "GET", base+"/datasets", nil), 403, nil)
	expect(t, request(h, "owner", "PUT", base+"/access", catalog.ProjectAccess{Subject: "reader", Role: "read"}), 204, nil)
	expect(t, request(h, "reader", "GET", base+"/datasets", nil), 200, nil)
	expect(t, request(h, "reader", "GET", base+"/access", nil), 403, nil)
	expect(t, request(h, "reader", "POST", base+"/datasets", map[string]string{"name": "denied"}), 403, nil)
	expect(t, request(h, "owner", "PUT", base+"/access", catalog.ProjectAccess{Subject: "reader", Role: "operate"}), 204, nil)
	expect(t, request(h, "reader", "POST", base+"/datasets", map[string]string{"name": "permitted"}), 201, nil)
	expect(t, request(h, "reader", "PUT", base+"/access", catalog.ProjectAccess{Subject: "root", Role: "manage"}), 403, nil)
	expect(t, request(h, "owner", "PUT", base+"/access", catalog.ProjectAccess{Subject: "reader"}), 204, nil)
	expect(t, request(h, "reader", "GET", base+"/datasets", nil), 403, nil)
	var projects []catalog.Project
	expect(t, request(h, "reader", "GET", "/api/v1/projects", nil), 200, &projects)
	if len(projects) != 0 {
		t.Fatalf("revoked project still listed: %+v", projects)
	}
}

func TestFrozenDatasetRevisions(t *testing.T) {
	h, source := fixtureCatalog(t)
	project := createProject(t, h, "owner", "dataset")
	other := createProject(t, h, "owner", "other")
	source.project = project.ID
	base := "/api/v1/projects/" + project.ID
	image := "registry.example/task@sha256:" + strings.Repeat("a", 64)
	verifier := catalog.Verifier{Ref: "rules@1", Image: image, Command: []string{"/check"}, Private: true,
		Metrics: []catalog.Metric{{Name: "match", Required: true}}}
	expect(t, request(h, "owner", "POST", base+"/verifiers", verifier), 201, nil)
	expect(t, request(h, "owner", "POST", base+"/verifiers", verifier), 201, nil)
	verifier.Command[0] = "/changed"
	expect(t, request(h, "owner", "POST", base+"/verifiers", verifier), 409, nil)
	var visible []catalog.Verifier
	expect(t, request(h, "owner", "GET", base+"/verifiers", nil), 200, &visible)
	if len(visible) != 1 || visible[0].Image != "" || len(visible[0].Command) != 0 {
		t.Fatalf("private verifier details in response: %+v", visible)
	}
	task := catalog.Task{Ref: "task@1", Image: image, VerifierRef: verifier.Ref, Instruction: "score candidate"}
	expect(t, request(h, "owner", "POST", "/api/v1/projects/"+other.ID+"/tasks", task), 404, nil)
	expect(t, request(h, "owner", "POST", base+"/tasks", task), 201, nil)

	var dataset catalog.Dataset
	expect(t, request(h, "owner", "POST", base+"/datasets", map[string]any{
		"name": "scored dataset", "input_schema": json.RawMessage(`{"type":"integer"}`),
		"output_schema": json.RawMessage(`{"type":"string"}`),
	}), 201, &dataset)
	items := base + "/datasets/" + dataset.ID + "/items"
	expect(t, request(h, "owner", "GET", "/api/v1/projects/"+other.ID+"/datasets/"+dataset.ID+"/items", nil), 404, nil)
	revision := catalog.DatasetItemRevision{Input: json.RawMessage(`"wrong type"`), ExpectedOutput: json.RawMessage(`"ok"`), TaskRef: task.Ref}
	expect(t, request(h, "owner", "POST", items, revision), 400, nil)
	revision.Input = json.RawMessage(`1`)
	revision.Source = &catalog.TraceSource{TraceID: "production", ObservationID: "mismatched"}
	expect(t, request(h, "owner", "POST", items, revision), 404, nil)
	revision.Source.ObservationID = "tool-call"
	var initial catalog.DatasetItem
	expect(t, request(h, "owner", "POST", items, revision), 201, &initial)
	var snapshot catalog.DatasetVersion
	expect(t, request(h, "owner", "GET", items, nil), 200, &snapshot)
	if len(snapshot.Items) != 1 || snapshot.Items[0].Source == nil || snapshot.Items[0].Source.ObservationID != "tool-call" {
		t.Fatalf("source was not retained: %+v", snapshot)
	}

	revision.PreviousRevisionID = initial.RevisionID
	revision.Input = json.RawMessage(`2`)
	var first, second *httptest.ResponseRecorder
	var wg sync.WaitGroup
	wg.Go(func() { first = request(h, "owner", "PUT", items+"/"+initial.ID, revision) })
	wg.Go(func() { second = request(h, "owner", "PUT", items+"/"+initial.ID, revision) })
	wg.Wait()
	if second.Code == 200 {
		first, second = second, first
	}
	var updated catalog.DatasetItem
	expect(t, first, 200, &updated)
	expect(t, second, 409, nil)
	if updated.ID != initial.ID || updated.RevisionID == initial.RevisionID {
		t.Fatalf("item identity or revision was not preserved: %+v", updated)
	}
	removal := items + "/" + initial.ID + "?revision_id=" + updated.RevisionID
	expect(t, request(h, "owner", "DELETE", removal, nil), 204, nil)
	expect(t, request(h, "owner", "DELETE", removal, nil), 204, nil)
	var current, historical catalog.DatasetVersion
	expect(t, request(h, "owner", "GET", items, nil), 200, &current)
	expect(t, request(h, "owner", "GET", items+"?at="+url.QueryEscape(snapshot.At.Format(time.RFC3339Nano)), nil), 200, &historical)
	if len(current.Items) != 0 || len(historical.Items) != 1 || string(historical.Items[0].Input) != "1" ||
		historical.Items[0].Task.Ref != task.Ref {
		t.Fatalf("timepoint did not reconstruct original revision: current=%+v historical=%+v", current, historical)
	}
}

func TestPinnedAgentRegistration(t *testing.T) {
	h, _ := fixtureCatalog(t)
	project := createProject(t, h, "owner", "agents")
	target := "/api/v1/projects/" + project.ID + "/agents"
	registration := catalog.AgentExecution{AgentID: "subject", Version: "v1", Image: "registry.example/agent:mutable"}
	expect(t, request(h, "owner", "POST", target, registration), 400, nil)
	registration.Image = "registry.example/other-project/agent@sha256:" + strings.Repeat("b", 64)
	expect(t, request(h, "owner", "POST", target, registration), 403, nil)
	registration.Image = "registry.example/agent@sha256:" + strings.Repeat("b", 64)
	var agent catalog.AgentExecution
	expect(t, request(h, "owner", "POST", target, registration), 201, &agent)
	if agent.Ref != "subject@v1" {
		t.Fatalf("agent execution ref = %q", agent.Ref)
	}
	expect(t, request(h, "owner", "POST", target, registration), 201, nil)
	registration.Command = []string{"/different"}
	expect(t, request(h, "owner", "POST", target, registration), 409, nil)
	var agents []catalog.AgentExecution
	expect(t, request(h, "owner", "GET", target, nil), 200, &agents)
	if len(agents) != 1 || agents[0].Ref != agent.Ref {
		t.Fatalf("unexpected agent executions: %+v", agents)
	}
}
