package imagebuild

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"bootstrapping/internal/domainerr"
)

func TestContextPaths(t *testing.T) {
	for _, paths := range [][]string{
		{"../outside"}, {"app/../outside"}, {"app//bad"}, {"/etc/file"}, {"D:/windows"},
		{`app\escape`}, {"app/con.txt"}, {"app/file."}, {"a", "a/file"},
		{"A/file", "a/other"}, {"A/file", "A/File"}, {"a", "a"},
	} {
		t.Run(strings.Join(paths, ","), func(t *testing.T) {
			input := Request{Name: "test-image", Dockerfile: "FROM scratch\n"}
			for _, path := range paths {
				input.Files = append(input.Files, File{Path: path})
			}
			if err := input.normalize("key"); !errors.Is(err, domainerr.ErrInvalid) {
				t.Fatalf("invalid context accepted: %v", err)
			}
		})
	}
}

func TestContextIsCanonicalAndStagedSeparately(t *testing.T) {
	input := Request{
		Name:       "agent",
		Dockerfile: "FROM scratch\nCOPY app/config /config\n",
		Files: []File{
			{Path: "app/config", Content: []byte("fixture")},
			{Path: ".dockerignore", Content: []byte(".git\n")},
		},
	}
	reordered := input
	reordered.Files = []File{input.Files[1], input.Files[0]}
	if err := input.normalize("test-1"); err != nil {
		t.Fatal(err)
	}
	if err := reordered.normalize("test-1"); err != nil {
		t.Fatal(err)
	}
	want, err := input.checksum()
	if err != nil {
		t.Fatal(err)
	}
	got, err := reordered.checksum()
	if err != nil || want != got {
		t.Fatalf("ordered digest = %q, reordered = %q (%v)", want, got, err)
	}
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := stageInput(root, input); err != nil {
		t.Fatal(err)
	}
	data, err := root.ReadFile(filepath.Join("context", "app", "config"))
	if err != nil || string(data) != "fixture" {
		t.Fatalf("staged context = %q (%v)", data, err)
	}
	data, err = root.ReadFile(filepath.Join("dockerfile", "Dockerfile"))
	if err != nil || string(data) != input.Dockerfile {
		t.Fatalf("staged Dockerfile = %q (%v)", data, err)
	}
	if _, err := root.Stat(filepath.Join("context", "Dockerfile")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Dockerfile unexpectedly present in build context: %v", err)
	}
}

func TestManagedImagesAreScoped(t *testing.T) {
	prefix := "registry.example.org:5000/touchstone"
	digest := "sha256:" + strings.Repeat("a", 64)
	ours := prefix + "/" + projectNamespace("ours") + "/verifier"
	theirs := prefix + "/" + projectNamespace("theirs") + "/verifier"
	s := Service{repository: prefix}
	for _, tc := range []struct {
		ref string
		err error
	}{
		{ours + "@" + digest, nil},
		{theirs + "@" + digest, domainerr.ErrForbidden},
		{ours + ":latest", domainerr.ErrInvalid},
		{ours + "@anything", domainerr.ErrInvalid},
		{prefix + "-public/base@" + digest, domainerr.ErrForbidden},
		{strings.Replace(ours, "registry.example.org", "Registry.Example.Org", 1) + "@" + digest, nil},
		{strings.Replace(theirs, "registry.example.org", "Registry.Example.Org", 1) + "@" + digest, domainerr.ErrForbidden},
		{strings.Replace(theirs, "registry.example.org", "registry.example.org.", 1) + "@" + digest, domainerr.ErrForbidden},
		{strings.Replace(ours, ":5000", ":5001", 1) + "@" + digest, domainerr.ErrForbidden},
		{strings.Replace(ours, ":5000", "", 1) + "@" + digest, domainerr.ErrForbidden},
		{"docker.io/library/python@" + digest, nil},
	} {
		if err := s.ValidateImage("ours", tc.ref); !errors.Is(err, tc.err) {
			t.Errorf("ValidateImage(%q) = %v, want %v", tc.ref, err, tc.err)
		}
	}
}

func TestSourcePolicyAllowsOnlyOwnedManagedBases(t *testing.T) {
	prefix := "registry.example.org:5000/touchstone"
	namespace := projectNamespace("ours")
	digest := "sha256:" + strings.Repeat("a", 64)
	data, err := sourcePolicy(prefix, namespace)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Rules []struct {
			Action   string
			Selector struct {
				Identifier string
			}
		}
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		source  string
		allowed bool
	}{
		{"local://context", true},
		{"local://dockerfile", true},
		{"local://other", false},
		{"https://example.com/file", false},
		{"git://example.com/org/project", false},
		{"docker-image://docker.io/library/python:3.12", true},
		{"docker-image://" + prefix + "/" + namespace + "/base@" + digest, true},
		{"docker-image://" + prefix + "/" + namespace + "/base:latest", false},
		{"docker-image://" + prefix + "/" + projectNamespace("theirs") + "/base@" + digest, false},
		{"docker-image://REGISTRY.EXAMPLE.ORG:5000/elsewhere/base@" + digest, false},
		{"docker-image://registry.example.org.:5001/public/base@" + digest, false},
	} {
		allowed := true
		for _, rule := range doc.Rules {
			if regexp.MustCompile(rule.Selector.Identifier).MatchString(tc.source) {
				allowed = rule.Action == "ALLOW"
			}
		}
		if allowed != tc.allowed {
			t.Errorf("policy permit(%q) = %v, want %v", tc.source, allowed, tc.allowed)
		}
	}
}
