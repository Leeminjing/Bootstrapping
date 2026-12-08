package evidence

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"bootstrapping/internal/domainerr"
)

func TestObservationOrderingPreservesTreeAndRejectsUnknownParents(t *testing.T) {
	start := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	result, err := orderedObservations([]Observation{
		{ID: "tool", ParentID: "model", Name: "Tool invocation", Kind: "tool"},
		{ID: "model", Name: "Model step", Kind: "model"},
	}, map[string]bool{"trial": true}, "trial", start)
	if err != nil {
		t.Fatal(err)
	}
	if len(result) != 2 || result[0].ID != "model" || result[0].ParentID != "trial" || result[1].ID != "tool" {
		t.Fatalf("unexpected observations: %+v", result)
	}
	for _, broken := range [][]Observation{
		{{ID: "a", Name: "from another trace", Kind: "span", ParentID: "another-root"}},
		{{ID: "a", Name: "A", Kind: "span", ParentID: "b"}, {ID: "b", Name: "B", Kind: "span", ParentID: "a"}},
	} {
		_, err := orderedObservations(broken, map[string]bool{"trial": true}, "trial", start)
		if !errors.Is(err, domainerr.ErrInvalid) {
			t.Fatalf("expected invalid observation tree: %v", err)
		}
	}
}

func TestComparisonUsesMatchingRevisionsAndDistinguishesZeroFromMissing(t *testing.T) {
	zero, one := 0.0, 1.0
	candidate := map[string]ProjectedItem{
		"same": {RevisionID: "original", Scores: map[string]Aggregate{
			"accuracy": {Value: &zero}, "latency": {},
		}},
		"edited": {RevisionID: "edited", Scores: map[string]Aggregate{"accuracy": {Value: &zero}}},
	}
	baseline := map[string]ProjectedItem{
		"same": {RevisionID: "original", Scores: map[string]Aggregate{
			"accuracy": {Value: &one}, "latency": {Value: &one},
		}},
		"edited":  {RevisionID: "original", Scores: map[string]Aggregate{"accuracy": {Value: &one}}},
		"removed": {RevisionID: "original"},
	}
	result := alignItems(candidate, baseline)
	if len(result) != 3 {
		t.Fatalf("want all three items, got %+v", result)
	}
	if len(result[0].Deltas) != 0 || result[0].ItemID != "edited" || result[1].Candidate != nil ||
		!reflect.DeepEqual(result[2].Deltas, map[string]float64{"accuracy": -1}) {
		t.Fatalf("incorrect revision alignment or delta: %+v", result)
	}
}

func TestPrepareTrialArchivesOutputAndArtifactWithoutLosingZeroScore(t *testing.T) {
	blobs := memoryBlobs{}
	s := New(nil, blobs, nil)
	result, err := s.PrepareTrial(context.Background(), TrialResult{
		ProjectID: "p", ExperimentID: "e", ItemID: "i", TraceID: "trace", TrialID: "trial",
		Status: "scored", Output: json.RawMessage(`{"found":null}`),
		Scores:    []Score{{Metric: "accuracy", Value: 0, VerifierRef: "verify@1"}},
		Artifacts: []Artifact{{Key: "logs/test.log", Data: []byte("log contents")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	artifact := result.Artifacts[0]
	if string(blobs["p:"+artifact.SHA256]) != "log contents" || artifact.ContentType != "application/octet-stream" ||
		artifact.Size != 12 || artifact.Data != nil {
		t.Fatalf("wrong artifact reference: %+v", artifact)
	}
	var recording TrialResult
	if err := json.Unmarshal(blobs["p:"+result.Recording], &recording); err != nil {
		t.Fatal(err)
	}
	if len(recording.Scores) != 1 || recording.Scores[0].Value != 0 || recording.Scores[0].ID == "" ||
		string(recording.Output) != `{"found":null}` {
		t.Fatalf("archived recording is incomplete: %+v", recording)
	}
	left, _ := blobKey("p", artifact.SHA256)
	right, _ := blobKey("other", artifact.SHA256)
	if left == right {
		t.Fatal("project blobs use the same key")
	}
}

type memoryBlobs map[string][]byte

func (m memoryBlobs) Put(_ context.Context, project string, data []byte) (string, error) {
	digest := contentDigest(data)
	m[project+":"+digest] = append([]byte(nil), data...)
	return digest, nil
}

func (m memoryBlobs) Get(_ context.Context, project, digest string) ([]byte, error) {
	if data, ok := m[project+":"+digest]; ok {
		return data, nil
	}
	return nil, domainerr.ErrNotFound
}
