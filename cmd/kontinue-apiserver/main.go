package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kontinue-sh/kontinue/internal/apiserver"
	"github.com/kontinue-sh/kontinue/internal/config"
	"github.com/kontinue-sh/kontinue/internal/noderpc"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func main() {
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
		redisAddr       = config.EnvString(flag.CommandLine, "redis-addr", "Redis host:port or connection URL (REDIS_URL, REDIS_ADDR)", "REDIS_URL", "REDIS_ADDR")
		namespace       = flag.String("carrier-namespace", "default", "Namespace hosting pre-warmed Carrier Pods")
		carrierImg      = flag.String("carrier-image", apiserver.DefaultCarrierImage, "Placeholder container image for Carrier Pods")
		maxForkChildren = flag.Int("max-fork-children", apiserver.DefaultMaxForkChildren, "Maximum children in a newly accepted fork")
		forkParallelism = flag.Int("fork-parallelism", apiserver.DefaultForkParallelism, "Concurrent branch activations across fork requests per API replica")
		minIdleSlots    = flag.Int("min-idle-slots", 4, "Minimum pre-warmed Carrier Pods maintained per node")
		idleBurstBuffer = flag.Int("idle-burst-buffer", 2, "Extra idle Carrier Pods above min-idle maintained asynchronously")
		refillLimit     = flag.Int("active-refill-limit", apiserver.DefaultActiveRefillLimit, "Maximum starting spare Carrier Pods per node during foreground activation")
		coldBurstExtra  = flag.Int("cold-burst-extra", 1, "Extra Carrier Pods created on each cold allocate")
		kubeletInsec    = flag.Bool("kubelet-insecure-tls", false, "Skip Kubelet :10250 TLS cert verification in dev/Kind clusters")
		kubeletCA       = flag.String("kubelet-ca-file", os.Getenv("KUBELET_CA_FILE"), "Trusted PEM CA bundle for kubelet serving certificates")
		casURL          = config.EnvString(flag.CommandLine, "cas-url", "CAS HTTP base URL for physical snapshot GC", "CAS_HTTP_URL")
		localCASRoot    = flag.String("local-cas-fallback", os.Getenv("LOCAL_CAS_ROOT"), "Local/shared CAS root for physical GC")
	)
	flag.Parse()
	serverTLS, err := config.HTTPServerTLS(*httpCert, *httpKey)
	if err != nil {
		log.Fatalf("configure HTTPS listener: %v", err)
	}
	if *refillLimit < 1 {
		log.Fatal("active-refill-limit must be positive")
	}
	if *maxForkChildren < 1 || *forkParallelism < 1 {
		log.Fatal("fork limits must be positive")
	}
	if *pgDSN == "" && !*allowMemory {
		log.Fatal("configure POSTGRES_DSN or --postgres-dsn; local development can set --allow-in-memory-stores")
	}
	catalog, err := store.OpenRuntimeCatalog(*redisAddr, *allowMemory)
	if err != nil {
		log.Fatalf("configure runtime catalog: %v", err)
	}
	defer catalog.Close()

	var keys *config.ProjectedFile[apiserver.TenantKeys]
	if *keyFile != "" {
		if *allowAnonymous {
			log.Fatal("--allow-unauthenticated-tenants conflicts with a tenant credentials file")
		}
		var err error
		keys, err = apiserver.OpenTenantKeys(*keyFile)
		if err != nil {
			log.Fatalf("load tenant credentials: %v", err)
		}
	} else if !*allowAnonymous {
		log.Fatal("configure --tenant-keys-file or KONTINUE_TENANT_KEYS_FILE; local development can set --allow-unauthenticated-tenants")
	}

	var signingFile *config.ProjectedFile[config.SecretList]
	signingSecret := os.Getenv("KONTINUE_FILE_URL_SECRET")
	if path := os.Getenv("KONTINUE_FILE_URL_KEYS_FILE"); path != "" {
		signingFile = config.NewSecretListFile(path)
		if _, err := signingFile.Get(); err != nil {
			log.Fatalf("load file URL signing keys: %v", err)
		}
	} else if signingSecret == "" && !*allowAnonymous {
		log.Fatal("configure KONTINUE_FILE_URL_KEYS_FILE or KONTINUE_FILE_URL_SECRET so replicas share signed file links")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	nodeRPC, err := noderpc.Load(noderpc.API, "", *rpcInsecure)
	if err != nil {
		log.Fatalf("configure node RPC: %v", err)
	}
	prov, err := telemetry.Setup(ctx, telemetry.Config{ServiceName: "kontinue-apiserver"})
	if err != nil {
		log.Fatalf("telemetry setup: %v", err)
	}
	defer func() { _ = prov.Shutdown(context.Background()) }()

	var metaStore store.MetadataStore
	if *pgDSN != "" {
		pgStore, pgErr := store.NewPostgresMetadataStore(ctx, *pgDSN)
		if pgErr != nil {
			log.Fatalf("connect postgres: %v", pgErr)
		}
		defer pgStore.Close()
		if err := pgStore.MigrateVolumeStore(ctx, *volumeStoreID); err != nil {
			log.Fatalf("migrate metadata store: %v", err)
		}
		metaStore = pgStore
	} else {
		metaStore = store.NewMemoryMetadataStore()
	}

	var kubeClient kubernetes.Interface
	if kCfg, kErr := rest.InClusterConfig(); kErr == nil {
		kCfg.QPS = 200
		kCfg.Burst = 400
		kubeClient, err = kubernetes.NewForConfig(kCfg)
		if err != nil {
			log.Fatalf("configure Kubernetes client: %v", err)
		}
	} else if !errors.Is(kErr, rest.ErrNotInCluster) {
		log.Fatalf("load Kubernetes service account: %v", kErr)
	}

	replenisher := apiserver.NewCarrierPoolReplenisher(kubeClient, catalog, apiserver.ReplenisherConfig{
		Namespace:         *namespace,
		CarrierImage:      *carrierImg,
		Leader:            metaStore,
		MinIdlePerNode:    *minIdleSlots,
		IdleBurstBuffer:   *idleBurstBuffer,
		ColdBurstExtra:    *coldBurstExtra,
		ActiveRefillLimit: *refillLimit,
	})
	replenisher.Start(ctx)

	casBackend, err := storage.OpenBackend(ctx, *casURL, *localCASRoot)
	if err != nil {
		log.Fatalf("configure snapshot storage: %v", err)
	}

	kubelet, err := apiserver.NewHTTPSKubeletClient(os.Getenv("KUBELET_BEARER_TOKEN"), *kubeletCA, *kubeletInsec)
	if err != nil {
		log.Fatalf("configure kubelet checkpoint TLS: %v", err)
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
		FileURLSecret:       signingSecret,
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
		log.Printf("kontinue-apiserver listening on %s", *listenAddr)
		if err := config.ListenHTTP(httpSrv); err != nil && err != http.ErrServerClosed {
			log.Fatalf("apiserver error: %v", err)
		}
	}()

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
}
