package imagebuild

import (
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBuildKitPublishesAndScopesImage(t *testing.T) {
	address := os.Getenv("TOUCHSTONE_TEST_BUILDKIT_ADDRESS")
	if address == "" {
		t.Skip("set TOUCHSTONE_TEST_BUILDKIT_ADDRESS for the OCI publishing test")
	}
	certDir := os.Getenv("TOUCHSTONE_TEST_BUILDKIT_TLS_DIR")
	cfg := Config{
		Address:          address,
		TLSCAFile:        filepath.Join(certDir, "ca.crt"),
		TLSCertFile:      filepath.Join(certDir, "tls.crt"),
		TLSKeyFile:       filepath.Join(certDir, "tls.key"),
		RepositoryPrefix: os.Getenv("TOUCHSTONE_TEST_REGISTRY_PREFIX"),
	}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	builder := buildkit{config: cfg}
	namespace := projectNamespace(rand.Text())
	repo := cfg.RepositoryPrefix + "/" + namespace + "/build-smoke"
	baseInput := Request{
		Name:       "build-smoke",
		Dockerfile: "FROM scratch\nCOPY marker.txt /marker.txt\n",
		Files:      []File{{Path: "marker.txt", Content: []byte("verified")}},
	}
	baseDigest, err := builder.build(ctx, namespace, repo, repo+":base", baseInput)
	if err != nil || !imageDigest.MatchString(baseDigest) {
		t.Fatalf("base publish returned %q (%v)", baseDigest, err)
	}
	child := Request{Name: "build-smoke", Dockerfile: "FROM " + repo + "@" + baseDigest + "\nENV PUBLISH=confirmed\n"}
	childDigest, err := builder.build(ctx, namespace, repo, repo+":owned", child)
	if err != nil || !imageDigest.MatchString(childDigest) {
		t.Fatalf("digest-pinned same-project build returned %q (%v)", childDigest, err)
	}
	otherSpace := projectNamespace(rand.Text())
	otherRepo := strings.Replace(repo, "/"+namespace+"/", "/"+otherSpace+"/", 1)
	if digest, err := builder.build(ctx, otherSpace, otherRepo, otherRepo+":denied", child); err == nil {
		t.Fatalf("cross-project source unexpectedly published %q", digest)
	}
}
