package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kontinue-sh/kontinue/internal/apiserver"
	"github.com/kontinue-sh/kontinue/internal/config"
	"github.com/kontinue-sh/kontinue/internal/noderpc"
	"github.com/kontinue-sh/kontinue/internal/store"
	api "github.com/kontinue-sh/kontinue/pkg/apis/kontinue/v1alpha1"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("component", "kontinue-apiserver"))
	var (
		httpCert        = config.EnvString(flag.CommandLine, "http-cert-file", "PEM certificate chain for HTTPS", "KONTINUE_HTTP_CERT_FILE")
		httpKey         = config.EnvString(flag.CommandLine, "http-key-file", "PEM private key for HTTPS", "KONTINUE_HTTP_KEY_FILE")
		volumeStoreID   = flag.String("volume-store-id", "", "Shared volume store required for volume-backed placement")
		rpcInsecure     = flag.Bool("node-rpc-insecure", false, "Use plaintext node RPC for local development")
		requireEgress   = flag.Bool("require-egress-policy", true, "Require a worker enforcing Carrier egress on every new execution")
		allowAnonymous  = flag.Bool("allow-unauthenticated-tenants", false, "Serve a single unauthenticated tenant for local development")
		keyFile         = flag.String("tenant-keys-file", os.Getenv("KONTINUE_TENANT_KEYS_FILE"), "JSON file mapping tenants to bearer credentials")
		listenAddr      = flag.String("listen", ":8081", "HTTP API listen address")
		pgDSN           = config.EnvString(flag.CommandLine, "postgres-dsn", "PostgreSQL DSN (POSTGRES_DSN)", "POSTGRES_DSN")
		allowMemory     = flag.Bool("allow-in-memory-stores", false, "Allow process-local stores when endpoints are absent for local development")
		redisURL        = config.RedisURL(flag.CommandLine)
		namespace       = flag.String("carrier-namespace", "default", "Namespace hosting pre-warmed Carrier Pods")
		carrierImg      = flag.String("carrier-image", apiserver.DefaultCarrierImage, "Placeholder container image for Carrier Pods")
		maxForkChildren = flag.Int("max-fork-children", apiserver.DefaultMaxForkChildren, "Maximum children in a newly accepted fork")
		forkParallelism = flag.Int("fork-parallelism", apiserver.DefaultForkParallelism, "Concurrent branch activations across fork requests per API replica")
		minIdleSlots    = flag.Int("min-idle-slots", 4, "Minimum pre-warmed Carrier Pods maintained per node")
		idleBurstBuffer = flag.Int("idle-burst-buffer", 2, "Extra idle Carrier Pods above min-idle maintained asynchronously")
		adaptive        = flag.Int("adaptive-idle-extra", 0, "Maximum additional default idle slots per unmatched node (0 disables, max 32)")
		idleLimit       = flag.Int("idle-refill-limit", apiserver.DefaultIdleRefillLimit, "Maximum starting spare Carrier Pods per node")
		refillLimit     = flag.Int("active-refill-limit", apiserver.DefaultActiveRefillLimit, "Maximum starting spare Carrier Pods per node during foreground activation")
		coldBurstExtra  = flag.Int("cold-burst-extra", 0, "Extra Carrier Pods created on each cold allocate")
		kubeletInsec    = flag.Bool("kubelet-insecure-tls", false, "Skip Kubelet :10250 TLS cert verification in dev/Kind clusters")
		kubeletCA       = flag.String("kubelet-ca-file", os.Getenv("KUBELET_CA_FILE"), "Trusted PEM CA bundle for kubelet serving certificates")
		casURL          = config.EnvString(flag.CommandLine, "cas-url", "CAS HTTP base URL for physical snapshot GC", "CAS_HTTP_URL")
		localCASRoot    = flag.String("local-cas-fallback", os.Getenv("LOCAL_CAS_ROOT"), "Local/shared CAS root for physical GC")
	)
	flag.Parse()
	serverTLS, err := config.HTTPServerTLS(*httpCert, *httpKey)
	if err != nil {
		slog.Error("configure HTTPS listener", "error", err)
		os.Exit(1)
	}
	if *adaptive < 0 || *adaptive > 32 {
		slog.Error("adaptive-idle-extra must be 0..32")
		os.Exit(1)
	}
	if *refillLimit < 1 || *idleLimit < *refillLimit {
		slog.Error("require 1 <= active-refill-limit <= idle-refill-limit")
		os.Exit(1)
	}
	if *maxForkChildren < 1 || *forkParallelism < 1 {
		slog.Error("fork limits must be positive")
		os.Exit(1)
	}
	if *pgDSN == "" && !*allowMemory {
		slog.Error("configure POSTGRES_DSN or --postgres-dsn; local development can set --allow-in-memory-stores")
		os.Exit(1)
	}
	catalog, err := store.OpenRuntimeCatalog(*redisURL, *allowMemory)
	if err != nil {
		slog.Error("configure runtime catalog", "error", err)
		os.Exit(1)
	}
	defer catalog.Close()
	if *adaptive > 0 {
		catalog.EnablePoolDemand()
	}

	var keys *config.ProjectedFile[apiserver.TenantKeys]
	if *keyFile != "" {
		if *allowAnonymous {
			slog.Error("--allow-unauthenticated-tenants conflicts with a tenant credentials file")
			os.Exit(1)
		}
		var err error
		keys, err = apiserver.OpenTenantKeys(*keyFile)
		if err != nil {
			slog.Error("load tenant credentials", "error", err)
			os.Exit(1)
		}
	} else if !*allowAnonymous {
		slog.Error("configure --tenant-keys-file or KONTINUE_TENANT_KEYS_FILE; local development can set --allow-unauthenticated-tenants")
		os.Exit(1)
	}

	var signingFile *config.ProjectedFile[config.SecretList]
	if path := os.Getenv("KONTINUE_FILE_URL_KEYS_FILE"); path != "" {
		signingFile = config.NewSecretListFile(path)
		if _, err := signingFile.Get(); err != nil {
			slog.Error("load file URL signing keys", "error", err)
			os.Exit(1)
		}
	} else if !*allowAnonymous {
		slog.Error("configure KONTINUE_FILE_URL_KEYS_FILE so replicas share signed file links")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	nodeRPC, err := noderpc.Load(noderpc.API, "", *rpcInsecure)
	if err != nil {
		slog.Error("configure node RPC", "error", err)
		os.Exit(1)
	}
	prov, err := telemetry.Setup(ctx, telemetry.Config{ServiceName: "kontinue-apiserver"})
	if err != nil {
		slog.Error("telemetry setup", "error", err)
		os.Exit(1)
	}
	defer func() { _ = prov.Shutdown(context.Background()) }()

	var metaStore store.MetadataStore
	if *pgDSN != "" {
		pgStore, pgErr := store.NewPostgresMetadataStore(ctx, *pgDSN)
		if pgErr != nil {
			slog.Error("connect postgres", "error", pgErr)
			os.Exit(1)
		}
		defer pgStore.Close()
		if err := pgStore.InitializeVolumeStore(ctx, *volumeStoreID); err != nil {
			slog.Error("initialize metadata store", "error", err)
			os.Exit(1)
		}
		metaStore = pgStore
	} else {
		metaStore = store.NewMemoryMetadataStore()
	}

	var kubeClient kubernetes.Interface
	var pools dynamic.NamespaceableResourceInterface
	if kCfg, kErr := rest.InClusterConfig(); kErr == nil {
		kCfg.QPS = 200
		kCfg.Burst = 400
		kubeClient, err = kubernetes.NewForConfig(kCfg)
		if err != nil {
			slog.Error("configure Kubernetes client", "error", err)
			os.Exit(1)
		}
		client, err := dynamic.NewForConfig(kCfg)
		if err != nil {
			slog.Error("configure SandboxPool client", "error", err)
			os.Exit(1)
		}
		pools = client.Resource(api.GroupVersion.WithResource("sandboxpools"))
	} else if !errors.Is(kErr, rest.ErrNotInCluster) {
		slog.Error("load Kubernetes service account", "error", kErr)
		os.Exit(1)
	}

	replenisher := apiserver.NewCarrierPoolReplenisher(kubeClient, catalog, apiserver.ReplenisherConfig{
		Pools:             pools,
		Namespace:         *namespace,
		CarrierImage:      *carrierImg,
		Leader:            metaStore,
		MinIdlePerNode:    *minIdleSlots,
		IdleBurstBuffer:   *idleBurstBuffer,
		ColdBurstExtra:    *coldBurstExtra,
		ActiveRefillLimit: *refillLimit,
		AdaptiveIdleExtra: *adaptive,
		IdleRefillLimit:   *idleLimit,
	})
	replenisher.Start(ctx)

	casBackend, err := storage.OpenBackend(ctx, *casURL, *localCASRoot)
	if err != nil {
		slog.Error("configure snapshot storage", "error", err)
		os.Exit(1)
	}

	kubelet, err := apiserver.NewHTTPSKubeletClient(os.Getenv("KUBELET_BEARER_TOKEN"), *kubeletCA, *kubeletInsec)
	if err != nil {
		slog.Error("configure kubelet checkpoint TLS", "error", err)
		os.Exit(1)
	}
	srv := apiserver.NewServer(apiserver.ServerConfig{
		VolumeStoreID:       *volumeStoreID,
		RequireEgressPolicy: *requireEgress,
		MaxForkChildren:     *maxForkChildren,
		ForkParallelism:     *forkParallelism,
		NodeRPC:             nodeRPC,
		TraceCredentials:    telemetry.OperatorCredentialsFromEnv(),
		TenantKeyFile:       keys,
		FileURLKeyFile:      signingFile,
		Meta:                metaStore,
		Catalog:             catalog,
		Replenisher:         replenisher,
		Kubelet:             kubelet,
		Recorder:            prov.Recorder(),
		CAS:                 casBackend,
	})
	defer srv.Close()
	srv.StartBackgroundWorkers(ctx, 5*time.Second)

	httpSrv := &http.Server{
		Addr:              *listenAddr,
		TLSConfig:         serverTLS,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		slog.Info("listening", "address", *listenAddr)
		if err := config.ListenHTTP(httpSrv); err != nil && err != http.ErrServerClosed {
			slog.Error("apiserver error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
}
