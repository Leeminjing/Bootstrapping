package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"bootstrapping/internal/auth"
	"bootstrapping/internal/catalog"
	"bootstrapping/internal/db"
	"bootstrapping/internal/evaluation"
	"bootstrapping/internal/evidence"
	"bootstrapping/internal/httpapi"
	"bootstrapping/internal/imagebuild"
	"bootstrapping/internal/modelgateway"
	"bootstrapping/internal/sandbox"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type Command int

const (
	API Command = iota
	Worker
	Migrate
)

// Modules are the already-opened dependencies of the higher-level
// Bootstrapping composition root. Touchstone can run these modules on its own.
type Modules struct {
	DB                *pgxpool.Pool
	Catalog           *catalog.Service
	Evidence          *evidence.Service
	Blobs             *evidence.ObjectStore
	ImageBuilder      *imagebuild.Service
	Evaluation        *evaluation.Service
	Sandbox           *sandbox.Controller
	Gateway           *modelgateway.Gateway
	Temporal          client.Client
	OptimizationQueue string
}

type Optimization interface {
	RegisterRoutes(*http.ServeMux)
	RegisterWorker(worker.Worker)
	Dispatch(context.Context) error
}

type AssembleOptimization func(Modules) Optimization

func Main(command Command, assemble AssembleOptimization) {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:], command, assemble); err != nil {
		slog.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, command Command, assemble AssembleOptimization) error {
	cfg, err := readConfig(args)
	if err != nil {
		return err
	}
	if command == Migrate {
		pool, err := db.Open(ctx, cfg.Postgres.DSN)
		if err != nil {
			return fmt.Errorf("connect formal storage: %w", err)
		}
		defer pool.Close()
		return db.Migrate(ctx, pool, assemble != nil)
	}

	serviceName := "touchstone"
	if assemble != nil {
		serviceName = "bootstrapping"
	}
	if command == Worker {
		serviceName += "-worker"
	} else {
		serviceName += "-api"
	}
	metrics, stopTelemetry, err := openTelemetry(ctx, serviceName, cfg.Telemetry.OTLPEndpoint)
	if err != nil {
		return fmt.Errorf("configure telemetry: %w", err)
	}
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 7*time.Second)
		defer cancel()
		stopTelemetry(shutdown)
	}()
	services, closeServices, err := openModules(ctx, cfg, command)
	if err != nil {
		return err
	}
	defer closeServices()
	var optimization Optimization
	if assemble != nil {
		optimization = assemble(services)
	}
	if command == Worker {
		return runWorker(ctx, cfg, services, metrics, optimization)
	}
	return runAPI(ctx, cfg, services, metrics, optimization)
}

func openModules(ctx context.Context, cfg config, command Command) (_ Modules, closeModules func(), err error) {
	var m Modules
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	var cleanup []func()
	closeModules = func() {
		for i := len(cleanup) - 1; i >= 0; i-- {
			cleanup[i]()
		}
	}
	defer func() {
		if err != nil {
			for i := len(cleanup) - 1; i >= 0; i-- {
				cleanup[i]()
			}
		}
	}()
	m.DB, err = db.Open(ctx, cfg.Postgres.DSN)
	if err != nil {
		return m, nil, fmt.Errorf("connect formal storage: %w", err)
	}
	cleanup = append(cleanup, m.DB.Close)
	m.Blobs, err = evidence.NewObjectStore(ctx, evidence.S3Config{
		Endpoint: cfg.S3.Endpoint, Region: cfg.S3.Region, Bucket: cfg.S3.Bucket, ForcePathStyle: cfg.S3.ForcePathStyle,
	})
	if err != nil {
		return m, nil, fmt.Errorf("configure object storage: %w", err)
	}
	analytics, err := evidence.OpenClickHouse(ctx, cfg.ClickHouse.DSN)
	if err != nil {
		return m, nil, fmt.Errorf("configure analysis storage: %w", err)
	}
	cleanup = append(cleanup, func() { _ = analytics.Close() })
	m.Evidence = evidence.New(m.DB, m.Blobs, analytics)
	m.OptimizationQueue = cfg.Temporal.OptimizationTaskQueue
	var runner evaluation.Runner
	var validateImage func(string, string) error
	if command == API {
		m.ImageBuilder, err = imagebuild.New(m.DB, imagebuild.Config{
			Address: cfg.BuildKit.Address, TLSCAFile: cfg.BuildKit.TLSCAFile, TLSCertFile: cfg.BuildKit.TLSCertFile,
			TLSKeyFile: cfg.BuildKit.TLSKeyFile, RepositoryPrefix: cfg.Registry.RepositoryPrefix,
		})
		if err != nil {
			return m, nil, err
		}
		validateImage = m.ImageBuilder.ValidateImage
	}
	m.Catalog = catalog.New(m.DB, m.Evidence, validateImage)
	if command == Worker {
		m.Temporal, err = openTemporal(ctx, cfg.Temporal)
		if err != nil {
			return m, nil, fmt.Errorf("connect Temporal: %w", err)
		}
		cleanup = append(cleanup, m.Temporal.Close)
		kubeConfig, err := rest.InClusterConfig()
		if err != nil {
			return m, nil, fmt.Errorf("load in-cluster sandbox controller credentials: %w", err)
		}
		kube, err := kubernetes.NewForConfig(kubeConfig)
		if err != nil {
			return m, nil, fmt.Errorf("configure sandbox controller client: %w", err)
		}
		m.Sandbox, err = sandbox.NewController(m.DB, kube, sandbox.Config{
			Namespace: cfg.Sandbox.Namespace, RuntimeClassName: cfg.Sandbox.RuntimeClassName,
			NodeSelector: cfg.Sandbox.NodeSelector, ImagePullSecret: cfg.Sandbox.ImagePullSecret,
			RunnerImageRef: cfg.Runner.ImageRef, CallbackAddr: cfg.Runner.CallbackAddr, TLSCAFile: cfg.Runner.TLSCAFile,
			GatewayURL: cfg.ModelGateway.URL,
		})
		if err != nil {
			return m, nil, fmt.Errorf("configure isolated runtime: %w", err)
		}
		m.Gateway, err = modelgateway.Open(cfg.ModelGateway.UpstreamURL, cfg.ModelGateway.UpstreamCredentialSecretRef)
		if err != nil {
			return m, nil, err
		}
		runner = evaluation.NewSandboxRunner(m.Sandbox, m.Blobs)
	}
	m.Evaluation = evaluation.New(m.DB, m.Catalog, m.Evidence, runner)
	return m, closeModules, nil
}

func runAPI(ctx context.Context, cfg config, m Modules, metrics http.Handler, optimization Optimization) error {
	authenticator, err := auth.Open(ctx, cfg.OIDC)
	if err != nil {
		return fmt.Errorf("configure OIDC: %w", err)
	}
	business := http.NewServeMux()
	m.Catalog.RegisterRoutes(business)
	m.Evaluation.RegisterRoutes(business)
	m.Evidence.RegisterRoutes(business)
	m.ImageBuilder.RegisterRoutes(business)
	if optimization != nil {
		optimization.RegisterRoutes(business)
	}

	api := http.NewServeMux()
	registerHealth(api, metrics, m.DB.Ping)
	api.HandleFunc("GET /api/v1/auth/config", func(w http.ResponseWriter, r *http.Request) {
		httpapi.JSON(w, http.StatusOK, map[string]any{
			"issuer": cfg.OIDC.IssuerURL, "client_id": cfg.OIDC.BrowserClientID, "rsi_enabled": optimization != nil,
		})
	})
	api.HandleFunc("GET /api/v1/openapi.yaml", httpapi.OpenAPI)
	api.Handle("/api/", httpapi.Authenticate(business, authenticator.Verify, m.Catalog.RequireProjectAccess))
	api.Handle("/", workbench(os.DirFS("web/dist")))
	slog.Info("HTTP control plane listening", "address", cfg.HTTP.ListenAddr, "optimization", optimization != nil)
	return serveHTTP(ctx, cfg.HTTP.ListenAddr, otelhttp.NewHandler(api, "control-api"), "", "")
}

func runWorker(ctx context.Context, cfg config, m Modules, metrics http.Handler, optimization Optimization) error {
	if cfg.Runner.TLSCertFile == "" || cfg.Runner.TLSKeyFile == "" {
		return errors.New("runner.tls_cert_file and runner.tls_key_file are both required")
	}
	api := http.NewServeMux()
	registerHealth(api, metrics, m.DB.Ping)
	m.Gateway.RegisterRoutes(api, m.Sandbox.AuthorizeModel)
	server := grpc.NewServer(grpc.MaxRecvMsgSize(sandbox.MaxMessageBytes), grpc.MaxSendMsgSize(sandbox.MaxMessageBytes))
	m.Sandbox.RegisterRunnerServer(server)
	defer server.Stop()
	listen := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			server.ServeHTTP(w, r)
			return
		}
		api.ServeHTTP(w, r)
	})
	queue := cfg.Temporal.JobTaskQueue
	if optimization != nil {
		queue = cfg.Temporal.OptimizationTaskQueue
	}
	if queue == "" {
		return errors.New("the Temporal task queue must not be empty")
	}
	poller := worker.New(m.Temporal, queue, worker.Options{WorkerStopTimeout: 15 * time.Second})
	if optimization == nil {
		m.Evaluation.RegisterWorker(poller)
	} else {
		optimization.RegisterWorker(poller)
	}
	if err := poller.Start(); err != nil {
		return err
	}
	defer poller.Stop()
	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		return serveHTTP(groupCtx, cfg.Runner.GRPCListenAddr, listen, cfg.Runner.TLSCertFile, cfg.Runner.TLSKeyFile)
	})
	group.Go(func() error { return m.Sandbox.RunCleanup(groupCtx) })
	if optimization == nil {
		group.Go(func() error { return m.Evaluation.Dispatch(groupCtx, m.Temporal, queue) })
		group.Go(func() error { return m.Evidence.RunProjector(groupCtx) })
	} else {
		group.Go(func() error { return optimization.Dispatch(groupCtx) })
	}
	slog.Info("workflow worker listening", "queue", queue, "runner", cfg.Runner.GRPCListenAddr)
	err := group.Wait()
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
