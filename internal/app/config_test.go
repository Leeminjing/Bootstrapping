package app

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadConfigValidatesFieldsAndExpandsSecretsAsStrings(t *testing.T) {
	file := filepath.Join(t.TempDir(), "settings.json")
	t.Setenv("BOOTSTRAPPING_TEST_CONFIG_DSN", `postgres://db:5432/database?password="test"\example`)
	content := `{"postgres":{"dsn":"${BOOTSTRAPPING_TEST_CONFIG_DSN}"},"s3":{"force_path_style":false}}`
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := readConfig([]string{"--config", file})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Postgres.DSN != os.Getenv("BOOTSTRAPPING_TEST_CONFIG_DSN") || cfg.S3.ForcePathStyle ||
		cfg.HTTP.ListenAddr != ":8080" || cfg.Runner.GRPCListenAddr != ":9090" ||
		cfg.Temporal.JobTaskQueue != "touchstone-job" || cfg.Sandbox.RuntimeClassName != "kata" {
		t.Fatal("composition did not preserve configured values and apply defaults")
	}
	for _, content := range []string{
		`{"oidc":{"skip_signature":true}}`,
		`{"postgres":{"dsn":"${BOOTSTRAPPING_CONFIG_VARIABLE_THAT_DOES_NOT_EXIST}"}}`,
		`{} {}`,
	} {
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := readConfig([]string{"--config", file}); err == nil {
			t.Fatalf("invalid config was accepted: %s", content)
		}
	}
}
