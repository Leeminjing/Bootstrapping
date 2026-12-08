package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	runnerv1 "bootstrapping/api/runner/v1"
	"bootstrapping/internal/db"
	"bootstrapping/internal/db/dbtest"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func testImage(name, digit string) string {
	return "registry.example/" + name + "@sha256:" + strings.Repeat(digit, 64)
}

func testConfig() Config {
	return Config{
		Namespace: "execution", RuntimeClassName: "kata",
		NodeSelector:   map[string]string{"bootstrapping.io/node": "execution"},
		RunnerImageRef: testImage("runner", "a"), CallbackAddr: "runner.internal:9090",
		GatewayURL: "https://runner.internal:9090", ImagePullSecret: "registry",
	}
}

func TestKataPodSeparatesExecutionRoles(t *testing.T) {
	c := &Controller{cfg: testConfig()}
	spec := Spec{
		ProjectID: "project", OwnerID: "trial", Role: Agent,
		Image: testImage("task", "b"), AgentImage: testImage("agent", "c"),
		Model: "model@fixed", Deadline: time.Now().Add(time.Minute),
	}
	env := EnvironmentFor(spec)
	row := environmentRow{Environment: env, primaryExecutor: executorAgent, primaryToken: "agent", taskToken: "task", modelToken: "model"}
	pod := c.pod(row, spec)
	if !ownershipMatches(pod, row) || pod.Spec.RuntimeClassName == nil || *pod.Spec.RuntimeClassName != "kata" ||
		!reflect.DeepEqual(pod.Spec.NodeSelector, c.cfg.NodeSelector) {
		t.Fatalf("missing resource identity or Kata scheduling: %+v", pod.Spec)
	}
	dns := pod.Spec.DNSConfig
	if dns == nil || !reflect.DeepEqual(dns.Options, []corev1.PodDNSConfigOption{{Name: "ndots", Value: pointer("1")}}) {
		t.Fatal("sandbox must resolve the permitted callback FQDN before applying DNS search suffixes")
	}
	if pod.Spec.RestartPolicy != corev1.RestartPolicyNever || *pod.Spec.AutomountServiceAccountToken ||
		pod.Spec.HostNetwork || pod.Spec.HostPID || pod.Spec.HostIPC || *pod.Spec.ShareProcessNamespace ||
		pod.Spec.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatal("sandbox Pod has unsafe isolation or restart settings")
	}
	if got := []string{pod.Spec.InitContainers[0].Image, pod.Spec.Containers[0].Image, pod.Spec.Containers[1].Image}; !reflect.DeepEqual(got, []string{c.cfg.RunnerImageRef, spec.Image, spec.AgentImage}) {
		t.Fatalf("wrong frozen images: %v", got)
	}
	for _, image := range pod.Spec.Containers {
		security := image.SecurityContext
		if !*security.RunAsNonRoot || !*security.ReadOnlyRootFilesystem || *security.AllowPrivilegeEscalation ||
			!reflect.DeepEqual(security.Capabilities.Drop, []corev1.Capability{"ALL"}) {
			t.Fatalf("unsafe container security: %+v", security)
		}
	}
	if containsEnv(pod.Spec.Containers[0], "MODEL_GATEWAY_TOKEN") || !containsEnv(pod.Spec.Containers[1], "MODEL_GATEWAY_TOKEN") {
		t.Fatal("model access must target only the agent program when both images are pinned")
	}
	spec.Role = Verifier
	spec.AgentImage = ""
	verify := c.pod(environmentRow{Environment: EnvironmentFor(spec), primaryExecutor: executorTask, primaryToken: "verify"}, spec)
	if containsEnv(verify.Spec.Containers[0], "MODEL_GATEWAY_TOKEN") || verify.Name == pod.Name {
		t.Fatal("a private verifier must have its own environment without model credentials")
	}
}

func containsEnv(container corev1.Container, name string) bool {
	for _, env := range container.Env {
		if env.Name == name {
			return true
		}
	}
	return false
}

func TestEnvironmentJournalAndResourceRecovery(t *testing.T) {
	dsn := os.Getenv("BOOTSTRAPPING_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set BOOTSTRAPPING_TEST_POSTGRES_DSN to verify Runner journaling and recovery against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool := sandboxTestDatabase(t, ctx, dsn)
	kube := fake.NewClientset()
	kube.PrependReactor("create", "pods", func(action ktesting.Action) (bool, runtime.Object, error) {
		action.(ktesting.CreateAction).GetObject().(*corev1.Pod).UID = types.UID("pod-uid")
		return false, nil, nil
	})
	ctrl, err := NewController(pool, kube, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	spec := Spec{
		ProjectID: "p", OwnerID: "trial", Role: Agent, Image: testImage("agent", "a"),
		Model: "model@fixed", MaxOutputTokens: 42, ModelParameters: json.RawMessage(`{"temperature":0}`), Deadline: time.Now().Add(time.Minute),
	}
	env, err := ctrl.EnsureEnvironment(ctx, spec)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if again, err := ctrl.EnsureEnvironment(ctx, spec); err != nil || again != env {
		t.Fatalf("retry should reuse the environment: %+v %v", again, err)
	}
	var callback, model string
	if err := pool.QueryRow(ctx, "SELECT primary_token,model_token FROM sandbox_environments WHERE id=$1", env.ID).
		Scan(&callback, &model); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ctrl.AuthorizeModel(ctx, callback, spec.Model); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("callback credential must not authorize model calls")
	}
	if limit, options, err := ctrl.AuthorizeModel(ctx, model, spec.Model); err != nil || limit != 42 || !json.Valid(options) {
		t.Fatalf("frozen model grant: %d %s %v", limit, options, err)
	}
	if _, _, err := ctrl.AuthorizeModel(ctx, model, "other"); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("model grant accepted a different model")
	}

	server := &runnerServer{controller: ctrl}
	claim := &runnerv1.ClaimRequest{EnvironmentId: env.ID, Executor: executorTask, Token: callback}
	forged := &runnerv1.ClaimRequest{EnvironmentId: env.ID, Executor: executorTask, Token: model}
	if _, err := server.Claim(ctx, forged); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("model grant could claim a Runner operation: %v", err)
	}
	result := make(chan error, 1)
	request := Request{Kind: "agent", Input: json.RawMessage(`{"query":"hello"}`), Timeout: 8 * time.Second}
	go func() {
		output, err := ctrl.ExecuteEnvironment(ctx, env, "execute", request)
		if err == nil && string(output.Output) != "0" {
			err = errors.New("valid JSON zero did not survive execution")
		}
		result <- err
	}()
	op, err := server.Claim(ctx, claim)
	if err != nil || op.Id != "execute" {
		t.Fatalf("claim: %v %v", op, err)
	}
	if next, err := server.claim(ctx, claim); err != nil || next.Id != "" {
		t.Fatalf("claimed operation was replayed: %+v %v", next, err)
	}
	completion := &runnerv1.CompleteRequest{
		EnvironmentId: env.ID, Token: callback, Executor: executorTask, OperationId: "execute", ResultJson: []byte(`{"output":0}`),
	}
	for range 2 {
		if _, err := server.Complete(ctx, completion); err != nil {
			t.Fatalf("idempotent completion: %v", err)
		}
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	request.Timeout /= 2
	if output, err := ctrl.ExecuteEnvironment(ctx, env, "execute", request); err != nil || string(output.Output) != "0" {
		t.Fatalf("archived operation not returned on retry: %+v %v", output, err)
	}
	request.Input = json.RawMessage(`{"query":"changed"}`)
	if _, err := ctrl.ExecuteEnvironment(ctx, env, "execute", request); !errors.Is(err, ErrConflict) {
		t.Fatalf("operation reuse with changed input must conflict: %v", err)
	}
	pods := kube.CoreV1().Pods(ctrl.cfg.Namespace)
	if err := pods.Delete(ctx, env.ID, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl.EnsureEnvironment(ctx, spec); !errors.Is(err, ErrEnvironmentLost) {
		t.Fatalf("lost Sandbox must never silently replay: %v", err)
	}
	if _, err := pods.Get(ctx, env.ID, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("lost Pod was recreated: %v", err)
	}
	if err := ctrl.ReleaseEnvironment(ctx, EnvironmentFor(spec)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ctrl.AuthorizeModel(ctx, model, spec.Model); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("released sandbox retained its model lease: %v", err)
	}
	beforeScheduling := spec
	beforeScheduling.OwnerID = "cancelled-before-scheduling"
	if err := ctrl.ReleaseEnvironment(ctx, EnvironmentFor(beforeScheduling)); err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl.EnsureEnvironment(ctx, beforeScheduling); !errors.Is(err, ErrEnvironmentLost) {
		t.Fatalf("stale worker resurrected cancelled sandbox: %v", err)
	}
}

func sandboxTestDatabase(t *testing.T, ctx context.Context, dsn string) *pgxpool.Pool {
	t.Helper()
	pool := dbtest.Open(t, ctx, dsn, "sandbox")
	if err := db.Migrate(ctx, pool, false); err != nil {
		t.Fatal(err)
	}
	return pool
}
