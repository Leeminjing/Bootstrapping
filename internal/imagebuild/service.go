package imagebuild

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"bootstrapping/internal/domainerr"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const buildTimeout = 10 * time.Minute

type Service struct {
	db         *pgxpool.Pool
	repository string
	builder    func(context.Context, string, string, string, Request) (string, error)
}

type Config struct {
	Address          string
	TLSCAFile        string
	TLSCertFile      string
	TLSKeyFile       string
	RepositoryPrefix string
}

func New(db *pgxpool.Pool, config Config) (*Service, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}
	b := buildkit{config: config}
	return &Service{db: db, repository: config.RepositoryPrefix, builder: b.build}, nil
}

type Result struct {
	ImageRef string `json:"image_ref"`
	Digest   string `json:"digest"`
}

// ValidateImage checks ownership of service-managed registry references. Catalog
// validation separately requires pinned digests for all executable images.
func (s *Service) ValidateImage(project, image string) error {
	authority, prefix, hasPrefix := strings.Cut(s.repository, "/")
	imageAuthority, resource, qualified := splitRegistry(image, registryHost(authority))
	if registryHost(imageAuthority) != registryHost(authority) {
		return nil
	}
	// Recognize alternate spellings of the same registry before checking the
	// namespace; an alternate address cannot turn a managed image into an
	// unrestricted external reference.
	if !qualified || !strings.EqualFold(authority, imageAuthority) {
		return domainerr.ErrForbidden
	}
	projectPath := projectNamespace(project) + "/"
	if hasPrefix {
		projectPath = prefix + "/" + projectPath
	}
	local, ok := strings.CutPrefix(resource, projectPath)
	if !ok {
		return domainerr.ErrForbidden
	}
	name, digest, ok := strings.Cut(local, "@")
	if !ok || !imageName.MatchString(name) || !imageDigest.MatchString(digest) {
		return fmt.Errorf("%w: a managed image requires a repository and digest", domainerr.ErrInvalid)
	}
	return nil
}

func (s *Service) BuildExecutionImage(ctx context.Context, project, key string, input Request) (Result, error) {
	if err := input.normalize(key); err != nil {
		return Result{}, err
	}
	hash, err := input.checksum()
	if err != nil {
		return Result{}, err
	}
	lease := rand.Text()
	prior, err := s.claim(ctx, project, key, hash, lease)
	if err != nil || prior.ImageRef != "" {
		return prior, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, err := s.db.Exec(cleanup, `UPDATE image_builds SET lease_id=NULL, lease_until=NULL
			WHERE project_id=$1 AND idempotency_key=$2 AND lease_id=$3`, project, key, lease)
		if err != nil {
			slog.Error("release image build lease", "project", project, "lease", lease, "error", err)
		}
	}()

	namespace := projectNamespace(project)
	repo := s.repository + "/" + namespace + "/" + input.Name
	publishRef := repo + ":build-" + strings.ToLower(lease)
	run, cancel := context.WithTimeout(ctx, buildTimeout)
	defer cancel()
	digest, err := s.builder(run, namespace, repo, publishRef, input)
	if err != nil {
		return Result{}, fmt.Errorf("build or push %s: %w", publishRef, err)
	}
	if !imageDigest.MatchString(digest) {
		return Result{}, errors.New("BuildKit did not return a valid image digest")
	}

	// Finish the acknowledgement once a manifest has been pushed, even if the
	// client lost its connection. Only this lease can record the result.
	result := Result{ImageRef: repo + "@" + digest, Digest: digest}
	commit, done := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer done()
	updated, err := s.db.Exec(commit, `UPDATE image_builds
		SET image_ref=$4, image_digest=$5, lease_id=NULL, lease_until=NULL
		WHERE project_id=$1 AND idempotency_key=$2 AND lease_id=$3
		AND lease_until > clock_timestamp()`, project, key, lease, result.ImageRef, result.Digest)
	if err != nil {
		return Result{}, err
	}
	if updated.RowsAffected() != 1 {
		return Result{}, fmt.Errorf("%w: the build lease was lost", domainerr.ErrConflict)
	}
	return result, nil
}

func (s *Service) claim(ctx context.Context, project, key, hash, lease string) (Result, error) {
	var claimed string
	err := s.db.QueryRow(ctx, `INSERT INTO image_builds
		(project_id,idempotency_key,request_digest,lease_id,lease_until)
		VALUES ($1,$2,$3,$4,clock_timestamp()+make_interval(secs=>$5))
		ON CONFLICT (project_id,idempotency_key) DO UPDATE
		SET lease_id=EXCLUDED.lease_id,lease_until=EXCLUDED.lease_until
		WHERE image_builds.request_digest=EXCLUDED.request_digest
		  AND image_builds.image_ref IS NULL
		  AND (image_builds.lease_until IS NULL OR image_builds.lease_until<=clock_timestamp())
		RETURNING lease_id`, project, key, hash, lease, (buildTimeout + 30*time.Second).Seconds()).Scan(&claimed)
	if err == nil {
		return Result{}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Result{}, err
	}
	var storedHash string
	var result Result
	err = s.db.QueryRow(ctx, `SELECT request_digest,coalesce(image_ref,''),coalesce(image_digest,'')
		FROM image_builds WHERE project_id=$1 AND idempotency_key=$2`, project, key).
		Scan(&storedHash, &result.ImageRef, &result.Digest)
	if err != nil {
		return Result{}, err
	}
	if storedHash != hash {
		return Result{}, fmt.Errorf("%w: idempotency key already belongs to different build input", domainerr.ErrConflict)
	}
	if result.ImageRef == "" {
		return Result{}, fmt.Errorf("%w: image build is still in progress", domainerr.ErrConflict)
	}
	return result, nil
}
