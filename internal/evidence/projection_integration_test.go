package evidence

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"bootstrapping/internal/db"
	"bootstrapping/internal/db/dbtest"
	"bootstrapping/internal/domainerr"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestArchiveProjectionAndReplay(t *testing.T) {
	pgDSN, chDSN := os.Getenv("PINGCE_TEST_POSTGRES"), os.Getenv("PINGCE_TEST_CLICKHOUSE")
	if pgDSN == "" || chDSN == "" {
		t.Skip("set PINGCE_TEST_POSTGRES and PINGCE_TEST_CLICKHOUSE for evidence integration")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pool, project := isolatedEvidenceSchema(t, ctx, pgDSN)
	analytics, err := OpenClickHouse(ctx, chDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer analytics.Close()
	s := New(pool, memoryBlobs{}, analytics)
	if err := s.initProjection(ctx); err != nil {
		t.Fatal(err)
	}

	production := Trace{ID: "production", Name: "New source", Data: json.RawMessage(`{"unknown":null}`),
		Observations: []Observation{{ID: "root", Name: "request", Kind: "request"}}}
	if err := s.IngestTrace(ctx, project, production); err != nil {
		t.Fatal(err)
	}
	if err := s.IngestTrace(ctx, project, production); err != nil {
		t.Fatalf("identical source retry failed: %v", err)
	}
	if err := s.ValidateSource(ctx, project, production.ID, "root"); err != nil {
		t.Fatal(err)
	}
	if err := s.ValidateSource(ctx, "foreign", production.ID, "root"); !errors.Is(err, domainerr.ErrNotFound) {
		t.Fatalf("source crossed project boundary: %v", err)
	}

	trace := archivedExperiment(t, ctx, s, project, "candidate", 0)
	archivedExperiment(t, ctx, s, project, "baseline", 1)
	if ready, err := s.AnalysisReady(ctx, project, "candidate"); err != nil || ready {
		t.Fatalf("expected pending analysis before projection: ready=%v err=%v", ready, err)
	}
	if _, err := s.GetTrialEvidence(ctx, project, "candidate", "item", ""); !errors.Is(err, domainerr.ErrUnavailable) {
		t.Fatalf("attempts visible before projection: %v", err)
	}
	drainEvidenceEvents(t, ctx, s)
	result, err := s.GetTrialEvidence(ctx, project, "candidate", "item", "")
	if err != nil {
		t.Fatal(err)
	}
	if result.Item.TraceID != trace || len(result.Trials) != 2 || result.Trials[0].Status != "failed" ||
		result.Trials[1].RetryOf != result.Trials[0].TrialID || len(result.Trials[1].Scores) != 1 ||
		result.Trials[1].Scores[0].Value != 0 || result.Item.Scores["accuracy"].Missing != 1 {
		t.Fatalf("incorrect trial chain or coverage: %+v", result)
	}
	artifact, err := s.ReadArtifact(ctx, project, result.Trials[1].TrialID, "run/log.txt")
	if err != nil || string(artifact.Data) != "finished" {
		t.Fatalf("bad artifact: %q %v", artifact.Data, err)
	}
	experimentTrace, err := s.GetTrace(ctx, project, trace)
	if err != nil || len(experimentTrace.Observations) != 4 {
		t.Fatalf("incorrect experiment trace: %+v %v", experimentTrace, err)
	}
	sourceTrace, err := s.GetTrace(ctx, project, production.ID)
	var compact bytes.Buffer
	if err != nil || json.Compact(&compact, sourceTrace.Data) != nil || compact.String() != `{"unknown":null}` {
		t.Fatalf("incorrect production projection: %s %v", sourceTrace.Data, err)
	}
	comparison, err := s.CompareExperiments(ctx, project, "candidate", "baseline")
	if err != nil || !comparison.Comparable || len(comparison.Items) != 1 || comparison.Items[0].Deltas["accuracy"] != -1 {
		t.Fatalf("bad comparison: %+v %v", comparison, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE evidence_outbox SET delivered_at=NULL WHERE project_id=$1`, project); err != nil {
		t.Fatal(err)
	}
	drainEvidenceEvents(t, ctx, s)
	replayed, err := s.GetTrialEvidence(ctx, project, "candidate", "item", "")
	if err != nil || len(replayed.Trials) != 2 || len(replayed.Trials[1].Scores) != 1 || len(replayed.Trials[1].Artifacts) != 1 {
		t.Fatalf("replay duplicated evidence: %+v %v", replayed, err)
	}
}

func TestFormalEvidenceIsTransactionalBeforeClickHouseIngestion(t *testing.T) {
	dsn := os.Getenv("PINGCE_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("set PINGCE_TEST_POSTGRES for PostgreSQL evidence integration")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	pool, project := isolatedEvidenceSchema(t, ctx, dsn)
	s := New(pool, memoryBlobs{}, nil)
	trace := archivedExperiment(t, ctx, s, project, "experiment", 0)
	rows, err := pool.Query(ctx, projectionQuery, project, "experiment", "experiment", "experiment")
	if err != nil {
		t.Fatal(err)
	}
	counts := make(map[string]int)
	for rows.Next() {
		var record projectedRecord
		if err := rows.Scan(&record.Kind, &record.ID, &record.Parent, &record.Payload); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		counts[record.Kind]++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := map[string]int{"trace": 1, "observation": 4, "trial": 2, "trial_score": 1, "artifact": 1,
		"item": 1, "item_score": 1, "experiment": 1}
	if !reflect.DeepEqual(counts, want) {
		t.Fatalf("projection source is incomplete. got=%v, want=%v", counts, want)
	}
	if err := s.ValidateSource(ctx, project, trace, "experiment-scored"); !errors.Is(err, domainerr.ErrNotFound) {
		t.Fatalf("experimental trace could be used as a production source: %v", err)
	}
	simulateFailure := errors.New("application abort before commit")
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := s.CreateExperimentTrace(ctx, tx, project, "aborted", "i", "rev"); err != nil {
			return err
		}
		return simulateFailure
	})
	if !errors.Is(err, simulateFailure) {
		t.Fatalf("expected failed transaction: %v", err)
	}
	if err := s.ValidateSource(ctx, project, recordID("experiment-trace", "aborted", "i"), ""); !errors.Is(err, domainerr.ErrNotFound) {
		t.Fatalf("aborted experiment left source evidence behind: %v", err)
	}
}

func TestProjectScopedObjectsInS3(t *testing.T) {
	endpoint := os.Getenv("PINGCE_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("set PINGCE_TEST_S3_ENDPOINT and AWS test credentials for object-store integration")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	store, err := NewObjectStore(ctx, S3Config{Endpoint: endpoint, Region: "us-east-1", Bucket: "bootstrapping",
		ForcePathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	project := "evidence_" + rand.Text()
	payload := []byte("trial transcript")
	digest, err := store.Put(ctx, project, payload)
	if err != nil {
		t.Fatal(err)
	}
	replayDigest, err := store.Put(ctx, project, payload)
	if err != nil || replayDigest != digest {
		t.Fatalf("archive retry changed content address: %v", err)
	}
	recovered, err := store.Get(ctx, project, digest)
	if err != nil || !bytes.Equal(recovered, payload) {
		t.Fatalf("object restore failed: %v", err)
	}
	if _, err := store.Get(ctx, project+"-foreign", digest); err == nil {
		t.Fatal("blob contents crossed project boundary")
	}
}

func isolatedEvidenceSchema(t *testing.T, ctx context.Context, dsn string) (*pgxpool.Pool, string) {
	t.Helper()
	project := "evidence_" + strings.ToLower(rand.Text()[:16])
	pool := dbtest.Open(t, ctx, dsn, "evidence")
	if err := db.Migrate(ctx, pool, false); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO projects(id,name) VALUES ($1,'Test project')", project); err != nil {
		t.Fatal(err)
	}
	return pool, project
}

func drainEvidenceEvents(t *testing.T, ctx context.Context, s *Service) {
	t.Helper()
	for range 20 {
		processed, err := s.projectNext(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !processed {
			return
		}
	}
	t.Fatal("projector failed to drain a bounded number of events")
}

func archivedExperiment(t *testing.T, ctx context.Context, s *Service, project, experiment string, value float64) string {
	t.Helper()
	var trace string
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		trace, err = s.CreateExperimentTrace(ctx, tx, project, experiment, "item", "revision")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	firstID := experiment + "-failed"
	failed, err := s.PrepareTrial(ctx, TrialResult{ProjectID: project, ExperimentID: experiment, ItemID: "item",
		TraceID: trace, TrialID: firstID, Status: "failed", Error: "runner timed out"})
	if err != nil {
		t.Fatal(err)
	}
	scored, err := s.PrepareTrial(ctx, TrialResult{ProjectID: project, ExperimentID: experiment, ItemID: "item",
		TraceID: trace, TrialID: experiment + "-scored", RetryOf: firstID, Status: "scored",
		Scores:       []Score{{Metric: "accuracy", VerifierRef: "verifier@1", Value: value}},
		Observations: []Observation{{ID: "model", Name: "Agent execution", Kind: "model"}},
		Artifacts:    []Artifact{{Key: "run/log.txt", Data: []byte("finished")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	err = pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if err := s.ArchiveTrialResult(ctx, tx, failed); err != nil {
			return err
		}
		if err := s.ArchiveTrialResult(ctx, tx, scored); err != nil {
			return err
		}
		scores, err := s.ReadExperimentTrialScores(ctx, tx, project, experiment)
		if err != nil {
			return err
		}
		if len(scores[scored.TrialID]) != 1 || scores[scored.TrialID][0].Value != value {
			t.Fatalf("official score absent before analysis: %+v", scores)
		}
		return s.FinalizeExperiment(ctx, tx, Projection{ProjectID: project, ExperimentID: experiment, PlanDigest: "same-conditions",
			Items: []ProjectedItem{{ItemID: "item", RevisionID: "revision", TraceID: trace,
				Scores: map[string]Aggregate{"accuracy": {Value: &value, Valid: 1, Planned: 2, Missing: 1}}}}})
	})
	if err != nil {
		t.Fatal(err)
	}
	return trace
}
