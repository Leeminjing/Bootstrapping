package imagebuild

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"bootstrapping/internal/db"
	"bootstrapping/internal/db/dbtest"
	"bootstrapping/internal/domainerr"
)

func TestBuildRequestRecovery(t *testing.T) {
	dsn := os.Getenv("TOUCHSTONE_TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = os.Getenv("BOOTSTRAPPING_TEST_POSTGRES_DSN")
	}
	if dsn == "" {
		t.Skip("set BOOTSTRAPPING_TEST_POSTGRES_DSN for the PostgreSQL migration and build replay test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := dbtest.Open(t, ctx, dsn, "imagebuild")
	if err := db.Migrate(ctx, pool, false); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO projects (id,name) VALUES ('one','One'),('two','Two')"); err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	digest := "sha256:" + strings.Repeat("a", 64)
	s := Service{db: pool, repository: "registry.example.test/touchstone",
		builder: func(ctx context.Context, _, _, _ string, _ Request) (string, error) {
			if calls.Add(1) == 1 {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}
			return digest, nil
		}}
	input := Request{Name: "fixture", Dockerfile: "FROM scratch\n"}
	finished := make(chan error, 1)
	go func() {
		_, err := s.BuildExecutionImage(ctx, "one", "key", input)
		finished <- err
	}()
	select {
	case <-started:
	case err := <-finished:
		t.Fatalf("build did not start: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := s.BuildExecutionImage(ctx, "one", "key", input); !errors.Is(err, domainerr.ErrConflict) {
		t.Errorf("parallel duplicate build = %v, want conflict", err)
	}
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	replayed, err := s.BuildExecutionImage(ctx, "one", "key", input)
	if err != nil || replayed.Digest != digest || calls.Load() != 1 {
		t.Fatalf("committed replay = %#v (%v), BuildKit calls = %d", replayed, err, calls.Load())
	}
	otherInput := input
	otherInput.Dockerfile = "FROM scratch\nENV TEST=change\n"
	if _, err := s.BuildExecutionImage(ctx, "one", "key", otherInput); !errors.Is(err, domainerr.ErrConflict) {
		t.Errorf("replay with changed input = %v, want conflict", err)
	}

	hash, err := input.checksum()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO image_builds
		(project_id,idempotency_key,request_digest,lease_id,lease_until)
		VALUES ('two','key',$1,'crashed',clock_timestamp()-interval '1 minute')`, hash); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := s.BuildExecutionImage(ctx, "two", "key", input)
	if err != nil || calls.Load() != 2 || reclaimed.ImageRef == replayed.ImageRef {
		t.Errorf("expired lease replay = %#v (%v), BuildKit calls = %d", reclaimed, err, calls.Load())
	}
}
