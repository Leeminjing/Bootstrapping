package imagebuild

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"bootstrapping/internal/domainerr"
)

type Request struct {
	Name       string `json:"name"`
	Dockerfile string `json:"dockerfile"`
	Files      []File `json:"files,omitempty"`
}

type File struct {
	Path    string `json:"path"`
	Content []byte `json:"content"`
}

var (
	imageName      = regexp.MustCompile(`^[a-z0-9]+([._-][a-z0-9]+)*$`)
	imageDigest    = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
	fileName       = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)
	deviceName     = regexp.MustCompile(`(?i)^(con|prn|aux|nul|com[0-9]|lpt[0-9])([.]|$)`)
	idempotencyKey = regexp.MustCompile(`^[a-zA-Z0-9._:-]{1,128}$`)
)

func projectNamespace(project string) string {
	hash := sha256.Sum256([]byte(project))
	return "p-" + hex.EncodeToString(hash[:16])
}

func (r *Request) normalize(key string) error {
	switch {
	case !idempotencyKey.MatchString(key):
		return fmt.Errorf("%w: an Idempotency-Key of 1 to 128 letters, digits or ._:- is required", domainerr.ErrInvalid)
	case len(r.Name) > 63 || !imageName.MatchString(r.Name):
		return fmt.Errorf("%w: invalid lowercase image name", domainerr.ErrInvalid)
	case len(r.Dockerfile) > 256<<10 || strings.TrimSpace(r.Dockerfile) == "" || strings.Contains(r.Dockerfile, "\x00"):
		return fmt.Errorf("%w: Dockerfile must be text of at most 256 KiB", domainerr.ErrInvalid)
	case len(r.Files) > 1024:
		return fmt.Errorf("%w: at most 1024 context files are accepted", domainerr.ErrInvalid)
	}
	r.Files = slices.Clone(r.Files)
	slices.SortFunc(r.Files, func(a, b File) int { return strings.Compare(a.Path, b.Path) })
	files := make(map[string]bool, len(r.Files))
	dirs := make(map[string]string)
	size := len(r.Dockerfile)
	for i, file := range r.Files {
		if err := validatePath(file.Path); err != nil {
			return err
		}
		size += len(file.Content)
		if size > 20<<20 {
			return fmt.Errorf("%w: build context exceeds 20 MiB", domainerr.ErrInvalid)
		}
		if file.Content == nil {
			r.Files[i].Content = []byte{}
		}
		lower := strings.ToLower(file.Path)
		if files[lower] || dirs[lower] != "" {
			return fmt.Errorf("%w: conflicting context paths", domainerr.ErrInvalid)
		}
		files[lower] = true
		for parent := file.Path; strings.Contains(parent, "/"); {
			parent = parent[:strings.LastIndexByte(parent, '/')]
			lower := strings.ToLower(parent)
			if files[lower] || (dirs[lower] != "" && dirs[lower] != parent) {
				return fmt.Errorf("%w: conflicting context paths", domainerr.ErrInvalid)
			}
			dirs[lower] = parent
		}
	}
	return nil
}

func validatePath(name string) error {
	if !fs.ValidPath(name) || name == "." || len(name) > 255 || !filepath.IsLocal(filepath.FromSlash(name)) {
		return fmt.Errorf("%w: invalid context file path", domainerr.ErrInvalid)
	}
	for part := range strings.SplitSeq(name, "/") {
		if !fileName.MatchString(part) || strings.HasSuffix(part, ".") || deviceName.MatchString(part) {
			return fmt.Errorf("%w: nonportable context file path", domainerr.ErrInvalid)
		}
	}
	return nil
}

func (r Request) checksum() (string, error) {
	hash := sha256.New()
	if err := json.NewEncoder(hash).Encode(r); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}
