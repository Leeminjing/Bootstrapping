package app

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"

	"bootstrapping/internal/auth"
)

type config struct {
	HTTP struct {
		ListenAddr string `json:"listen_addr"`
	} `json:"http"`
	OIDC     auth.Config `json:"oidc"`
	Postgres struct {
		DSN string `json:"dsn"`
	} `json:"postgres"`
	Temporal temporalConfig `json:"temporal"`
	S3       struct {
		Endpoint       string `json:"endpoint"`
		Region         string `json:"region"`
		Bucket         string `json:"bucket"`
		ForcePathStyle bool   `json:"force_path_style"`
	} `json:"s3"`
	ClickHouse struct {
		DSN string `json:"dsn"`
	} `json:"clickhouse"`
	Sandbox struct {
		Namespace        string            `json:"namespace"`
		RuntimeClassName string            `json:"runtime_class_name"`
		NodeSelector     map[string]string `json:"node_selector"`
		ImagePullSecret  string            `json:"image_pull_secret"`
	} `json:"sandbox"`
	Runner struct {
		ImageRef       string `json:"image_ref"`
		CallbackAddr   string `json:"callback_addr"`
		GRPCListenAddr string `json:"grpc_listen_addr"`
		TLSCertFile    string `json:"tls_cert_file"`
		TLSKeyFile     string `json:"tls_key_file"`
		TLSCAFile      string `json:"tls_ca_file"`
	} `json:"runner"`
	BuildKit struct {
		Address     string `json:"address"`
		TLSCAFile   string `json:"tls_ca_file"`
		TLSCertFile string `json:"tls_cert_file"`
		TLSKeyFile  string `json:"tls_key_file"`
	} `json:"buildkit"`
	Registry struct {
		RepositoryPrefix string `json:"repository_prefix"`
	} `json:"registry"`
	ModelGateway struct {
		URL                         string `json:"url"`
		UpstreamURL                 string `json:"upstream_url"`
		UpstreamCredentialSecretRef string `json:"upstream_credential_secret_ref"`
	} `json:"model_gateway"`
	Telemetry struct {
		OTLPEndpoint string `json:"otlp_endpoint"`
	} `json:"telemetry"`
}

type temporalConfig struct {
	Address               string `json:"address"`
	Namespace             string `json:"namespace"`
	JobTaskQueue          string `json:"job_task_queue"`
	OptimizationTaskQueue string `json:"optimization_task_queue"`
	TLSServerName         string `json:"tls_server_name"`
	TLSCAFile             string `json:"tls_ca_file"`
	ClientCertFile        string `json:"client_cert_file"`
	ClientKeyFile         string `json:"client_key_file"`
}

func readConfig(args []string) (config, error) {
	var value config
	flags := flag.NewFlagSet("bootstrapping", flag.ContinueOnError)
	path := flags.String("config", "", "path to the JSON configuration file")
	if err := flags.Parse(args); err != nil {
		return value, err
	}
	if *path == "" || flags.NArg() != 0 {
		return value, errors.New("supply --config /path/to/config.json")
	}
	raw, err := os.ReadFile(*path)
	if err != nil {
		return value, err
	}
	var tree map[string]any
	initial := json.NewDecoder(bytes.NewReader(raw))
	initial.UseNumber()
	if err := initial.Decode(&tree); err != nil {
		return value, err
	}
	if tree == nil || initial.Decode(new(json.RawMessage)) != io.EOF {
		return value, errors.New("configuration must contain one JSON object")
	}
	expanded, err := expand(tree)
	if err != nil {
		return value, err
	}
	data, err := json.Marshal(expanded)
	if err != nil {
		return value, err
	}
	value.HTTP.ListenAddr = ":8080"
	value.S3.ForcePathStyle = true
	value.Temporal.JobTaskQueue = "touchstone-job"
	value.Temporal.OptimizationTaskQueue = "bootstrapping-run"
	value.Sandbox.RuntimeClassName = "kata"
	value.Runner.GRPCListenAddr = ":9090"
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return value, err
	}
	return value, nil
}

var placeholder = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

func expand(value any) (any, error) {
	switch input := value.(type) {
	case string:
		var missing string
		result := placeholder.ReplaceAllStringFunc(input, func(token string) string {
			name := token[2 : len(token)-1]
			replacement, ok := os.LookupEnv(name)
			if !ok {
				missing = name
			}
			return replacement
		})
		if missing != "" {
			return nil, fmt.Errorf("configuration environment variable %s is missing", missing)
		}
		return result, nil
	case map[string]any:
		for key, child := range input {
			expanded, err := expand(child)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", key, err)
			}
			input[key] = expanded
		}
	case []any:
		for i, child := range input {
			expanded, err := expand(child)
			if err != nil {
				return nil, err
			}
			input[i] = expanded
		}
	}
	return value, nil
}
