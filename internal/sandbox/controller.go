package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

const (
	applicationLabel = "app.kubernetes.io/name"
	environmentLabel = "bootstrapping.io/environment"
	roleLabel        = "bootstrapping.io/role"
	podUIDAnnotation = "bootstrapping.io/environment-id"
	executorTask     = "task"
	executorAgent    = "agent"
	executorOptimize = "optimizer"
)

var digestImage = regexp.MustCompile(`^[^\s@]+@sha256:[0-9a-f]{64}$`)

type Controller struct {
	pool *pgxpool.Pool
	kube kubernetes.Interface
	cfg  Config
	ca   string
}

func NewController(pool *pgxpool.Pool, kube kubernetes.Interface, cfg Config) (*Controller, error) {
	if pool == nil || kube == nil {
		return nil, errors.New("sandbox requires PostgreSQL and Kubernetes clients")
	}
	if cfg.Namespace == "" || len(cfg.NodeSelector) == 0 || !digestImage.MatchString(cfg.RunnerImageRef) {
		return nil, errors.New("sandbox requires a namespace, a dedicated node selector and a digest-pinned Runner image")
	}
	if cfg.RuntimeClassName == "" {
		cfg.RuntimeClassName = "kata"
	}
	if _, _, err := net.SplitHostPort(cfg.CallbackAddr); err != nil {
		return nil, fmt.Errorf("invalid runner callback address: %w", err)
	}
	gateway, err := url.Parse(cfg.GatewayURL)
	if err != nil || gateway.Scheme != "https" || gateway.Host == "" || gateway.User != nil {
		return nil, errors.New("sandbox requires a trusted HTTPS model gateway URL")
	}
	var pem []byte
	if cfg.TLSCAFile != "" {
		pem, err = os.ReadFile(cfg.TLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("read runner CA: %w", err)
		}
	}
	cfg.NodeSelector = maps.Clone(cfg.NodeSelector)
	return &Controller{pool: pool, kube: kube, cfg: cfg, ca: string(pem)}, nil
}

func validateSpec(spec Spec) error {
	if strings.TrimSpace(spec.ProjectID) == "" || strings.TrimSpace(spec.OwnerID) == "" ||
		spec.Deadline.IsZero() || spec.MaxOutputTokens < 0 {
		return errors.New("sandbox requires a project, an owner, a deadline and non-negative model limits")
	}
	switch spec.Role {
	case Agent, Verifier:
		if !digestImage.MatchString(spec.Image) ||
			(spec.AgentImage != "" && (spec.Role != Agent || !digestImage.MatchString(spec.AgentImage))) {
			return errors.New("sandbox requires digest-pinned execution images")
		}
	case Optimizer:
		if spec.Image != "" || spec.AgentImage != "" {
			return errors.New("optimization requires the configured IPython runner image")
		}
	default:
		return errors.New("invalid sandbox role")
	}
	if len(spec.ModelParameters) > 0 {
		var object map[string]json.RawMessage
		if err := json.Unmarshal(spec.ModelParameters, &object); err != nil || object == nil {
			return errors.New("frozen model parameters must be a JSON object")
		}
	}
	return nil
}

type environmentRow struct {
	Environment
	deadline        time.Time
	state           string
	uid             string
	primaryExecutor string
	primaryToken    string
	taskToken       string
	modelToken      string
}

func primaryExecutor(spec Spec) string {
	if spec.Role == Optimizer {
		return executorOptimize
	}
	if spec.AgentImage != "" && spec.AgentImage != spec.Image {
		return executorAgent
	}
	return executorTask
}

func credential() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b[:]), nil
}

func ownershipMatches(pod *corev1.Pod, r environmentRow) bool {
	return pod.Name == r.ID &&
		pod.Labels[applicationLabel] == "bootstrapping-sandbox" &&
		pod.Labels[environmentLabel] == strings.TrimPrefix(r.ID, "ts-") &&
		pod.Labels[roleLabel] == r.Role &&
		pod.Annotations[podUIDAnnotation] == r.ID &&
		(r.uid == "" || r.uid == string(pod.UID))
}

func livePod(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return false
	}
	for _, state := range pod.Status.ContainerStatuses {
		if state.State.Terminated != nil || state.RestartCount > 0 {
			return false
		}
	}
	return true
}

// EnsureEnvironment uses the same Pod name and UID across transport retries.
// A previously identified Pod that disappeared is a lost attempt/session.
func (c *Controller) EnsureEnvironment(ctx context.Context, spec Spec) (Environment, error) {
	if err := validateSpec(spec); err != nil {
		return Environment{}, err
	}
	env := EnvironmentFor(spec)
	data, err := json.Marshal(spec)
	if err != nil {
		return Environment{}, err
	}
	primary, err := credential()
	if err != nil {
		return Environment{}, err
	}
	task, err := credential()
	if err != nil {
		return Environment{}, err
	}
	model, err := credential()
	if err != nil {
		return Environment{}, err
	}
	// Commit authorization before the Runner starts. Pod creation and
	// release use a row lock to prevent a concurrent create-after-delete.
	if _, err := c.pool.Exec(ctx, `
		INSERT INTO sandbox_environments
		  (id,project_id,owner_id,role,spec,deadline,primary_executor,primary_token,task_token,model_token,state)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'active') ON CONFLICT (id) DO NOTHING`,
		env.ID, env.ProjectID, env.OwnerID, env.Role, data, spec.Deadline, primaryExecutor(spec), primary, task, model); err != nil {
		return Environment{}, fmt.Errorf("register environment: %w", err)
	}
	err = pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		row := environmentRow{Environment: env}
		var same bool
		err := tx.QueryRow(ctx, `
			SELECT state,pod_uid,primary_executor,primary_token,task_token,COALESCE(model_token,''),spec=$2::jsonb,deadline
			FROM sandbox_environments WHERE id=$1 FOR UPDATE`, env.ID, data).
			Scan(&row.state, &row.uid, &row.primaryExecutor, &row.primaryToken, &row.taskToken, &row.modelToken, &same, &row.deadline)
		if err != nil {
			return err
		}
		if row.state != "active" || !time.Now().Before(row.deadline) {
			return ErrEnvironmentLost
		}
		if !same {
			return ErrConflict
		}
		pods := c.kube.CoreV1().Pods(c.cfg.Namespace)
		pod, err := pods.Get(ctx, env.ID, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			if row.uid != "" {
				return ErrEnvironmentLost
			}
			pod, err = pods.Create(ctx, c.pod(row, spec), metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				pod, err = pods.Get(ctx, env.ID, metav1.GetOptions{})
			}
		}
		if err != nil {
			return fmt.Errorf("ensure sandbox Pod %s: %w", env.ID, err)
		}
		if !ownershipMatches(pod, row) {
			return ErrConflict
		}
		if !livePod(pod) {
			return ErrEnvironmentLost
		}
		_, err = tx.Exec(ctx, "UPDATE sandbox_environments SET pod_uid=$2 WHERE id=$1", env.ID, string(pod.UID))
		return err
	})
	return env, err
}

func (c *Controller) readEnvironment(ctx context.Context, env Environment) (environmentRow, error) {
	row := environmentRow{Environment: env}
	err := c.pool.QueryRow(ctx, `
		SELECT state,pod_uid,deadline,primary_executor
		FROM sandbox_environments WHERE id=$1 AND project_id=$2 AND owner_id=$3 AND role=$4`,
		env.ID, env.ProjectID, env.OwnerID, env.Role).Scan(&row.state, &row.uid, &row.deadline, &row.primaryExecutor)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrEnvironmentMissing
	}
	return row, err
}

func (c *Controller) requireLivePod(ctx context.Context, row environmentRow) error {
	if row.state != "active" || !time.Now().Before(row.deadline) {
		return ErrEnvironmentLost
	}
	pod, err := c.kube.CoreV1().Pods(c.cfg.Namespace).Get(ctx, row.ID, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return ErrEnvironmentLost
	}
	if err != nil {
		return err
	}
	if !ownershipMatches(pod, row) || !livePod(pod) {
		return ErrEnvironmentLost
	}
	return nil
}

func (c *Controller) ReleaseEnvironment(ctx context.Context, env Environment) error {
	spec := Spec{ProjectID: env.ProjectID, OwnerID: env.OwnerID, Role: env.Role}
	if env != EnvironmentFor(spec) || env.ProjectID == "" || env.OwnerID == "" {
		return ErrConflict
	}
	var row environmentRow
	row.Environment = env
	err := c.pool.QueryRow(ctx, `
		INSERT INTO sandbox_environments
		  (id,project_id,owner_id,role,spec,deadline,primary_executor,primary_token,task_token,state)
		VALUES ($1,$2,$3,$4,'{}'::jsonb,clock_timestamp(),$5,'','','released')
		ON CONFLICT (id) DO UPDATE SET state='releasing'
		WHERE sandbox_environments.project_id=EXCLUDED.project_id
		  AND sandbox_environments.owner_id=EXCLUDED.owner_id
		  AND sandbox_environments.role=EXCLUDED.role
		  AND sandbox_environments.state <> 'released'
		RETURNING pod_uid,state`, env.ID, env.ProjectID, env.OwnerID, env.Role, primaryExecutor(spec)).Scan(&row.uid, &row.state)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if row.state == "released" {
		// An owner may be canceled before its worker creates a sandbox.
		// Keep a terminal handle so a stale worker cannot start it later.
		return nil
	}
	pods := c.kube.CoreV1().Pods(c.cfg.Namespace)
	pod, err := pods.Get(ctx, env.ID, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return err
	case !ownershipMatches(pod, row):
		return ErrConflict
	default:
		uid := types.UID(pod.UID)
		err = pods.Delete(ctx, env.ID, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			current, err := pods.Get(ctx, env.ID, metav1.GetOptions{})
			if apierrors.IsNotFound(err) || (err == nil && current.UID != uid) {
				break
			}
			if err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
			}
		}
	}
	_, err = c.pool.Exec(ctx, `
		UPDATE sandbox_environments SET state='released',primary_token='',task_token='',model_token=NULL
		WHERE id=$1 AND state='releasing'`, env.ID)
	return err
}

// RunCleanup reconciles deadlines and interrupted cleanup using stable handles.
func (c *Controller) RunCleanup(ctx context.Context) error {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		if err := c.cleanup(ctx); err != nil && ctx.Err() == nil {
			slog.Error("sandbox cleanup", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (c *Controller) cleanup(ctx context.Context) error {
	rows, err := c.pool.Query(ctx, `
		SELECT id,project_id,owner_id,role FROM sandbox_environments
		WHERE state='releasing' OR (state='active' AND deadline<=clock_timestamp())
		ORDER BY deadline LIMIT 100`)
	if err != nil {
		return err
	}
	environments, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Environment])
	if err != nil {
		return err
	}
	var releaseErrors []error
	for _, env := range environments {
		releaseCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		err := c.ReleaseEnvironment(releaseCtx, env)
		cancel()
		if err != nil {
			releaseErrors = append(releaseErrors, fmt.Errorf("release %s: %w", env.ID, err))
		}
	}
	return errors.Join(releaseErrors...)
}
