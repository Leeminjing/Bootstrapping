package imagebuild

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

type buildkit struct{ config Config }

func (c Config) validate() error {
	address, err := url.Parse(c.Address)
	if err != nil || address.Scheme != "tcp" || address.Hostname() == "" ||
		!validPort(address.Port()) || address.Path != "" || address.User != nil ||
		address.RawQuery != "" || address.Fragment != "" || address.ForceQuery {
		return errors.New("buildkit.address must be tcp://host:port")
	}
	if c.TLSCAFile == "" || c.TLSCertFile == "" || c.TLSKeyFile == "" {
		return errors.New("remote BuildKit requires the configured TLS CA, client certificate and private key")
	}
	ca, err := os.ReadFile(c.TLSCAFile)
	if err != nil {
		return fmt.Errorf("read BuildKit TLS CA: %w", err)
	}
	if !x509.NewCertPool().AppendCertsFromPEM(ca) {
		return errors.New("buildkit.tls_ca_file contains no certificates")
	}
	if _, err := tls.LoadX509KeyPair(c.TLSCertFile, c.TLSKeyFile); err != nil {
		return fmt.Errorf("load BuildKit client TLS key pair: %w", err)
	}
	return validateRepository(c.RepositoryPrefix)
}

var dnsLabel = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)

func validateRepository(prefix string) error {
	err := errors.New("registry.repository_prefix must be a registry host with an optional lowercase repository path")
	host, repository, hasPath := strings.Cut(prefix, "/")
	name, port, hasPort := strings.Cut(host, ":")
	if (!hasPort && name != "localhost" && !strings.Contains(name, ".")) ||
		(hasPort && !validPort(port)) || len(prefix) > 140 {
		return err
	}
	for label := range strings.SplitSeq(name, ".") {
		if len(label) > 63 || !dnsLabel.MatchString(label) {
			return err
		}
	}
	if hasPath {
		for segment := range strings.SplitSeq(repository, "/") {
			if !imageName.MatchString(segment) {
				return err
			}
		}
	}
	return nil
}

func validPort(s string) bool {
	value, err := strconv.ParseUint(s, 10, 16)
	return err == nil && value != 0
}

func registryHost(authority string) string {
	name, _, _ := strings.Cut(authority, ":")
	switch host := strings.ToLower(strings.TrimSuffix(name, ".")); host {
	case "index.docker.io", "registry-1.docker.io":
		return "docker.io"
	default:
		return host
	}
}

func splitRegistry(image, managedHost string) (authority, resource string, qualified bool) {
	authority, resource, qualified = strings.Cut(image, "/")
	if qualified && (strings.ContainsAny(authority, ".:") || registryHost(authority) == "localhost" ||
		registryHost(authority) == managedHost) {
		return authority, resource, true
	}
	return "docker.io", image, false
}

func (b buildkit) build(ctx context.Context, namespace, repo, publishRef string, input Request) (string, error) {
	stage, err := os.MkdirTemp("", "touchstone-build-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(stage)
	root, err := os.OpenRoot(stage)
	if err != nil {
		return "", err
	}
	defer root.Close()
	if err := stageInput(root, input); err != nil {
		return "", err
	}
	policy, err := sourcePolicy(b.config.RepositoryPrefix, namespace)
	if err != nil {
		return "", err
	}
	if err := root.WriteFile("sources.json", policy, 0600); err != nil {
		return "", err
	}
	// Keep the bundled frontend even when a submitted Dockerfile declares a
	// different one. Only the isolated worker executes Dockerfile instructions.
	cmd := exec.CommandContext(ctx, "buildctl",
		"--addr", b.config.Address, "--tlscacert", b.config.TLSCAFile,
		"--tlscert", b.config.TLSCertFile, "--tlskey", b.config.TLSKeyFile,
		"build", "--frontend", "dockerfile.v0",
		"--local", "context="+filepath.Join(stage, "context"),
		"--local", "dockerfile="+filepath.Join(stage, "dockerfile"),
		"--opt", "cmdline=touchstone",
		"--opt", "force-network-mode=none",
		"--opt", "build-arg:BUILDKIT_CACHE_MOUNT_NS="+namespace,
		"--source-policy-file", filepath.Join(stage, "sources.json"),
		"--metadata-file", filepath.Join(stage, "metadata.json"),
		"--output", "type=image,name="+publishRef+",push=true,oci-mediatypes=true")
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", err
	}
	data, err := root.ReadFile("metadata.json")
	if err != nil {
		return "", err
	}
	var meta struct {
		Digest string `json:"containerimage.digest"`
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return "", fmt.Errorf("decode exported metadata for %s: %w", repo, err)
	}
	return meta.Digest, nil
}

func stageInput(root *os.Root, input Request) error {
	if err := root.Mkdir("dockerfile", 0700); err != nil {
		return err
	}
	if err := root.Mkdir("context", 0700); err != nil {
		return err
	}
	if err := root.WriteFile(filepath.Join("dockerfile", "Dockerfile"), []byte(input.Dockerfile), 0644); err != nil {
		return err
	}
	for _, file := range input.Files {
		name := filepath.Join("context", filepath.FromSlash(file.Path))
		if err := root.MkdirAll(filepath.Dir(name), 0755); err != nil {
			return err
		}
		if err := root.WriteFile(name, file.Content, 0644); err != nil {
			return err
		}
	}
	return nil
}

func sourcePolicy(repo, namespace string) ([]byte, error) {
	type selector struct {
		Identifier string `json:"identifier"`
		MatchType  string `json:"match_type"`
	}
	type rule struct {
		Action   string   `json:"action"`
		Selector selector `json:"selector"`
	}
	authority, prefixPath, hasPath := strings.Cut(repo, "/")
	hostname := registryHost(authority)
	hostnamePattern := regexp.QuoteMeta(hostname)
	if hostname == "docker.io" {
		hostnamePattern = `(docker\.io|index\.docker\.io|registry-1\.docker\.io)`
	}
	managed := "^docker-image://(?i:" + hostnamePattern + `\.?)(:[0-9]+)?/`
	owned := "^docker-image://(?i:" + regexp.QuoteMeta(authority) + ")/"
	if hasPath {
		owned += regexp.QuoteMeta(prefixPath + "/")
	}
	// BuildKit applies the last matching rule. Only the staged local inputs and
	// OCI bases are allowed; a managed base must belong to this project.
	rules := []rule{
		{Action: "DENY", Selector: selector{Identifier: "^.*$", MatchType: "REGEX"}},
		{Action: "ALLOW", Selector: selector{Identifier: "^(local://(context|dockerfile)$|docker-image://.+$)", MatchType: "REGEX"}},
		{Action: "DENY", Selector: selector{Identifier: managed, MatchType: "REGEX"}},
		{Action: "ALLOW", Selector: selector{Identifier: owned + namespace + "/[a-z0-9._-]+(:[^@]+)?@sha256:[a-f0-9]{64}$", MatchType: "REGEX"}},
	}
	return json.Marshal(struct {
		Version int    `json:"version"`
		Rules   []rule `json:"rules"`
	}{Version: 1, Rules: rules})
}
