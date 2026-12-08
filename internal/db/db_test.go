package db_test

import (
	"context"
	"os"
	"testing"
	"time"

	"bootstrapping/internal/db"
	"bootstrapping/internal/db/dbtest"
)

func TestStandaloneMigrationAndUpgradePreserveProjects(t *testing.T) {
	dsn := os.Getenv("BOOTSTRAPPING_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set BOOTSTRAPPING_TEST_POSTGRES_DSN to exercise schema migration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store := dbtest.Open(t, ctx, dsn, "migration")

	for range 2 {
		if err := db.Migrate(ctx, store, false); err != nil {
			t.Fatal(err)
		}
	}
	var touchstoneOnly bool
	if err := store.QueryRow(ctx, "SELECT to_regclass('evaluation_jobs') IS NOT NULL AND to_regclass('rsi_agent_versions') IS NULL").Scan(&touchstoneOnly); err != nil || !touchstoneOnly {
		t.Fatalf("independent migration produced the wrong schema: %v", err)
	}
	if _, err := store.Exec(ctx, "INSERT INTO projects(id,name) VALUES ('example','Existing project')"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := db.Migrate(ctx, store, true); err != nil {
			t.Fatal(err)
		}
	}
	var upgraded bool
	if err := store.QueryRow(ctx, "SELECT to_regclass('rsi_agent_versions') IS NOT NULL AND EXISTS (SELECT 1 FROM projects WHERE id='example' AND name='Existing project')").Scan(&upgraded); err != nil || !upgraded {
		t.Fatalf("Bootstrapping upgrade failed to retain existing project: %v", err)
	}
}
