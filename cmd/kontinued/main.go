package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	imagesapi "github.com/containerd/containerd/api/services/images/v1"
	"github.com/kontinue-sh/kontinue/internal/capturework"
	"github.com/kontinue-sh/kontinue/internal/config"
	"github.com/kontinue-sh/kontinue/internal/egress"
	"github.com/kontinue-sh/kontinue/internal/health"
	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/internal/node/hydrator"
	"github.com/kontinue-sh/kontinue/internal/node/p2p"
	"github.com/kontinue-sh/kontinue/internal/node/probe"
	"github.com/kontinue-sh/kontinue/internal/noderpc"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

const defaultContainerdSocket = "/run/containerd/containerd.sock"

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("component", "kontinued"))
	preparedGuests := flag.Int("prepared-guests-per-node", 0, "Number of idle Carriers to prepare from the configured golden snapshot")
	preparedSnapshot := flag.String("prepared-snapshot", "", "Published golden memory snapshot for prepared Carriers")
	preparedDigest := flag.String("prepared-manifest-digest", "", "Publication digest of the prepared golden snapshot")
	activationConcurrency := flag.Int("activation-concurrency", hydrator.DefaultActivationConcurrency, "Maximum simultaneous sandbox activations on this worker")
	nativeRestoreConcurrency := flag.Int("native-restore-concurrency", hydrator.DefaultNativeRestoreConcurrency, "Maximum simultaneous native memory restores on this worker")
	var (
		rpcInsecure   = flag.Bool("node-rpc-insecure", false, "Use plaintext node RPC for local development")
		nodeID        = flag.String("node-id", os.Getenv("NODE_NAME"), "Kubernetes Node name")
		nodeIP        = flag.String("node-ip", os.Getenv("NODE_IP"), "Node routable IP")
		grpcListen    = flag.String("grpc-listen", ":9090", "NodeControl & P2P gRPC listen address")
		httpListen    = flag.String("http-listen", ":8082", "Health & /debug/traces HTTP listen address")
		httpCert      = config.EnvString(flag.CommandLine, "http-cert-file", "PEM certificate chain for HTTPS", "KONTINUE_HTTP_CERT_FILE")
		httpKey       = config.EnvString(flag.CommandLine, "http-key-file", "PEM private key for HTTPS", "KONTINUE_HTTP_KEY_FILE")
		criSock       = flag.String("containerd-sock", defaultContainerdSocket, "Upstream containerd socket")
		shimAdminSock = flag.String("shim-admin-sock", "/run/kontinue/cri-shim-admin.sock", "kontinue-cri-shim admin socket")
		pageServer    = flag.Bool("serve-arenafs", false, "Serve cold memory pages on the private node socket")
		pageSocket    = flag.String("arenafs-socket", "", "Unix socket of the independent ArenaFS service")
		hooksSock     = flag.String("arena-hooks-sock", "/run/kontinue/arena-hooks.sock", "Unix socket for kontinue-runsc callbacks")
		l1Dir         = flag.String("l1-tmpfs-dir", "/run/kontinue-arena/l1-tmpfs", "L1 tmpfs directory for pinned golden templates")
		l2Dir         = flag.String("l2-cas-dir", "/var/lib/kontinue-arena/cas", "L2 NVMe CAS chunk directory")
		viewsDir      = flag.String("views-dir", "/var/lib/kontinue-arena/views", "Restore views & ArenaFS mount root")
		egressFile    = flag.String("egress-policy-file", os.Getenv("KONTINUE_EGRESS_POLICY_FILE"), "Operator outbound network policy for new Carrier executions")
		volumeStoreID = flag.String("volume-store-id", "", "Expected identity in the shared root .kontinue-volume-store file")
		volumeRoot    = flag.String("volume-root-dir", "/var/lib/kontinue-volumes", "Persistent volume root shared by sandbox executions")
		arenaHelper   = flag.String("arena-helper", "/usr/local/bin/kontinue-arena-helper", "Path to Rust kontinue-arena-helper binary")
		runscWrapper  = flag.String("runsc-bin", "/usr/local/bin/kontinue-runsc", "Path to Rust kontinue-runsc wrapper")
		allowMemory   = flag.Bool("allow-in-memory-stores", false, "Allow process-local stores when endpoints are absent for local development")
		redisURL      = config.RedisURL(flag.CommandLine)
		casURL        = config.EnvString(flag.CommandLine, "cas-url", "S3/MinIO HTTP base URL (empty uses local FS CAS)", "CAS_HTTP_URL")
		localCASRoot  = flag.String("local-cas-fallback", "/var/lib/kontinue-arena/remote-cas", "Fallback shared CAS directory")
	)
	var limits arena.Budget
	flag.Uint64Var(&limits.MaxBytes, "arena-max-bytes", 0, "Worker Arena allocated byte watermark (zero disables)")
	flag.Uint64Var(&limits.MaxInodes, "arena-max-inodes", 0, "Worker Arena inode watermark (zero disables)")
	flag.Parse()
	if err := limits.ValidateLayout(arenaRoot, *l2Dir, *viewsDir); err != nil || (*pageServer && limits.Enabled()) {
		slog.Error("arena budgets require the worker daemon and default cas and views paths")
		os.Exit(1)
	}
	if *preparedGuests < 0 || (*preparedGuests > 0 && (!protocol.ValidSnapshotID(*preparedSnapshot) || !protocol.ValidChunkHash(*preparedDigest) || *egressFile == "")) {
		slog.Error("prepared guests require a published snapshot ID, its digest and an egress policy file")
		os.Exit(1)
	}
	if *activationConcurrency < 1 {
		slog.Error("activation-concurrency must be positive")
		os.Exit(1)
	}
	if *nativeRestoreConcurrency < 1 {
		slog.Error("native-restore-concurrency must be positive")
		os.Exit(1)
	}
	if *nodeID == "" {
		h, _ := os.Hostname()
		*nodeID = h
	}
	if *nodeIP == "" {
		*nodeIP = "127.0.0.1"
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	nodeRPC, err := noderpc.Load(noderpc.Worker, *nodeID, *rpcInsecure)
	if err != nil {
		slog.Error("configure node RPC", "error", err)
		os.Exit(1)
	}
	serviceName := "kontinued"
	if *pageServer {
		serviceName = "kontinue-arenafs"
	}
	prov, err := telemetry.Setup(ctx, telemetry.Config{
		ServiceName: serviceName,
		NodeID:      *nodeID,
	})
	if err != nil {
		slog.Error("telemetry setup", "error", err)
		os.Exit(1)
	}
	defer func() { _ = prov.Shutdown(context.Background()) }()

	casBackend, err := storage.OpenBackend(ctx, *casURL, *localCASRoot)
	if err != nil {
		slog.Error("configure snapshot storage", "error", err)
		os.Exit(1)
	}

	if *pageServer {
		if err := serveArenaFS(ctx, *pageSocket, arena.ManagerConfig{
			NodeID:      *nodeID,
			NodeRPC:     nodeRPC,
			RemoteStore: casBackend,
			L2CASDir:    *l2Dir,
			ViewsDir:    *viewsDir,
			Recorder:    prov.Recorder(),
		}); err != nil {
			slog.Error("startup failed", "error", err)
			os.Exit(1)
		}
		return
	}
	serverTLS, err := config.HTTPServerTLS(*httpCert, *httpKey)
	if err != nil {
		slog.Error("configure HTTPS listener", "error", err)
		os.Exit(1)
	}
	catalog, err := store.OpenRuntimeCatalog(*redisURL, *allowMemory)
	if err != nil {
		slog.Error("configure runtime catalog", "error", err)
		os.Exit(1)
	}
	defer catalog.Close()

	// Bind both endpoints before reconciling guests or advertising capacity.
	grpcLis, err := net.Listen("tcp", *grpcListen)
	if err != nil {
		slog.Error("listen gRPC", "address", *grpcListen, "error", err)
		os.Exit(1)
	}
	defer grpcLis.Close()
	httpLis, err := net.Listen("tcp", *httpListen)
	if err != nil {
		slog.Error("listen HTTP", "address", *httpListen, "error", err)
		os.Exit(1)
	}
	defer httpLis.Close()
	if serverTLS != nil {
		httpLis = tls.NewListener(httpLis, serverTLS)
	}
	advertiseGRPC := net.JoinHostPort(*nodeIP, strconv.Itoa(grpcLis.Addr().(*net.TCPAddr).Port))
	scratch := filepath.Join(*l2Dir, "scratch")
	lock, err := hydrator.LockNodeState(scratch)
	if err != nil {
		slog.Error("lock node ownership", "error", err)
		os.Exit(1)
	}
	defer lock.Close()
	pageHints, _ := catalog.(arena.PageHintStore)
	arenaMgr, err := arena.NewManager(arena.ManagerConfig{
		PageHints:        pageHints,
		PageServerSocket: *pageSocket,
		LookupPeer:       catalog.GetNodeHeartbeat,
		NodeRPC:          nodeRPC,
		NodeID:           *nodeID,
		P2PAddr:          advertiseGRPC,
		L1TmpfsDir:       *l1Dir,
		L2CASDir:         *l2Dir,
		ViewsDir:         *viewsDir,
		HooksSockPath:    *hooksSock,
		RustArenaHelper:  *arenaHelper,
		RemoteStore:      casBackend,
		Recorder:         prov.Recorder(),
	})
	if err != nil {
		slog.Error("arena manager", "error", err)
		os.Exit(1)
	}
	defer arenaMgr.Shutdown()
	go func() {
		if err := arenaMgr.RestorePinnedIndex(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("recover L1 template index", "error", err)
		}
	}()
	go maintainCheckpointStorage(ctx, arenaMgr, scratch)
	capacity := &arenaMonitor{limits: limits, root: arenaRoot, backend: casBackend, manager: arenaMgr}

	criConn, err := grpc.NewClient("unix://"+*criSock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		slog.Error("dial containerd", "error", err)
		os.Exit(1)
	}
	defer criConn.Close()

	var policy *config.ProjectedFile[egress.Profiles]
	if *egressFile != "" {
		if mode := os.Getenv("KONTINUE_GVISOR_NETWORK"); mode != "" && mode != "host" {
			slog.Error("Carrier egress policy requires gVisor host networking inside the Pod namespace")
			os.Exit(1)
		}
		policy, err = config.OpenProjectedFile(*egressFile, egress.Parse)
		if err != nil {
			slog.Error("load Carrier egress policy", "error", err)
			os.Exit(1)
		}
	}
	var volumeStore *hydrator.VolumeStore
	var storageProbe volumeStoreProbe
	if *volumeStoreID != "" {
		volumeStore, err = hydrator.NewVolumeStore(*volumeRoot, *volumeStoreID, os.Getenv("KONTINUE_HOST_NSENTER") == "true")
		if err != nil {
			slog.Error("startup failed", "error", err)
			os.Exit(1)
		}
		go storageProbe.run(ctx, volumeStore.Check)
	}
	criRT := runtimeapi.NewRuntimeServiceClient(criConn)
	// The image metadata lookup and ctr mount must address the same store.
	ctrAddr := os.Getenv("CONTAINERD_ADDRESS")
	if ctrAddr == "" {
		ctrAddr = defaultContainerdSocket
	}
	var images imagesapi.ImagesClient
	if *criSock == ctrAddr {
		images = imagesapi.NewImagesClient(criConn)
	}
	driver := hydrator.NewGVisorSandboxDriver(hydrator.GVisorDriverConfig{
		NativeRestoreConcurrency: *nativeRestoreConcurrency,

		Images:          images,
		VolumeStore:     volumeStore,
		RunscWrapperBin: *runscWrapper,
		EgressPolicy:    policy,
		RunscStateRoot:  "/run/kontinue/runsc",
		BundlesDir:      "/var/lib/kontinue-arena/bundles",
		BaseRootfsCache: filepath.Join(arenaRoot, "base-rootfs"),
		VolumeRootDir:   *volumeRoot,
	})
	runscVersion, err := driver.RunscVersion(ctx)
	if err != nil {
		slog.Error("probe worker runtime", "error", err)
		os.Exit(1)
	}
	fp, err := probe.DetectNodeFingerprint(runscVersion)
	if err != nil {
		slog.Error("probe worker hardware", "error", err)
		os.Exit(1)
	}
	svc := hydrator.NewService(hydrator.ServiceConfig{
		ActivationConcurrency:  *activationConcurrency,
		ArenaPressure:          capacity.pressure,
		PreparedGuests:         *preparedGuests,
		PreparedSnapshotID:     *preparedSnapshot,
		PreparedManifestDigest: *preparedDigest,
		Carriers:               criRT,
		NodeID:                 *nodeID,
		NodeIP:                 *nodeIP,
		NodeGRPCAddr:           advertiseGRPC,
		ScratchDir:             scratch,
		VolumeRootDir:          *volumeRoot,
		ShimAdminURL:           *shimAdminSock,
		Fingerprint:            fp,
		Arena:                  arenaMgr,
		Driver:                 driver,
		Routes:                 catalog,
	})

	watcher := hydrator.NewCarrierPodWatcher(criRT, catalog, hydrator.WatcherConfig{
		NodeID:       *nodeID,
		NodeIP:       *nodeIP,
		NodeGRPCAddr: advertiseGRPC,
	})
	svc.SetCarrierWatcher(watcher)
	recovered, err := svc.Recover(ctx)
	if err != nil {
		slog.Error("recover sandbox ownership", "error", err)
		os.Exit(1)
	}
	defer func() { <-recovered }()
	capacity.service = svc
	go capacity.run(ctx)
	watcher.Start(ctx)
	svc.StartPreparedGuests(ctx)

	rpcOptions := append(nodeRPC.ServerOptions(),
		grpc.UnaryInterceptor(telemetry.UnaryServerInterceptor("kontinued")),
		grpc.StreamInterceptor(telemetry.StreamServerInterceptor("kontinued")),
	)
	grpcSrv := grpc.NewServer(rpcOptions...)
	protocol.RegisterNodeControlServer(grpcSrv, svc)
	protocol.RegisterNodeArenaP2PServer(grpcSrv, p2p.NewServer(arenaMgr))

	mux := http.NewServeMux()
	checks := []func(context.Context) error{catalog.Ping, arenaMgr.CheckPageServer}
	if volumeStore != nil {
		checks = append(checks, func(context.Context) error {
			if !storageProbe.ready() {
				return errors.New("shared volume store unavailable")
			}
			return nil
		})
	}
	var runtimeProbe carrierEgressProbe
	if policy != nil {
		checks = append(checks, func(context.Context) error {
			if !runtimeProbe.ready.Load() {
				return errors.New("carrier egress runtime unavailable")
			}
			_, err := policy.Get()
			return err
		})
	}
	mux.HandleFunc("GET /readyz", health.Readiness(checks...))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	operator := telemetry.OperatorCredentialsFromEnv()
	mux.HandleFunc(protocol.PathCarrierMetrics, operator.Protect(watcher.CarrierMetrics))
	mux.HandleFunc(protocol.PathDebugTraces, operator.Handler(prov.Recorder(), arenaMgr.PageServerTraces))
	httpSrv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	// Periodic node heartbeat reporting L1 pins and CPU compatibility fingerprint.
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		memoryProbeFailed := false
		publish := func() {
			pager, pagerErr := arenaMgr.PageServerInstance(ctx)
			svc.RefreshOwnership(ctx, pager)
			memory, err := probe.ReadMemoryStats("/proc/meminfo")
			if err != nil && !memoryProbeFailed {
				slog.Warn("node memory sample unavailable", "error", err)
			}
			memoryProbeFailed = err != nil
			carrierEgress := false
			if policy != nil && runtimeProbe.available(ctx) {
				_, err := policy.Get()
				carrierEgress = err == nil
			}
			var availableVolumeStore string
			if storageProbe.ready() {
				availableVolumeStore = *volumeStoreID
			}
			if err := catalog.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{
				ActivationConcurrency: *activationConcurrency,
				ArenaPressure:         capacity.pressure(),
				CaptureReview:         arenaMgr.CaptureReview(),
				RetentionReview:       svc.RetentionReview(),

				RemoteMemoryRestore: pagerErr == nil,
				VolumeStoreID:       availableVolumeStore,
				CarrierEgress:       carrierEgress,
				NodeID:              *nodeID,
				NodeIP:              *nodeIP,
				GRPCAddr:            advertiseGRPC,
				P2PAddr:             advertiseGRPC,
				KubeletPort:         10250,
				FilesystemRestore:   true, // This daemon uses the standalone gVisor driver.
				TotalMemBytes:       memory.TotalBytes,
				FreeMemBytes:        memory.AvailableBytes,
				ActiveSandboxes:     svc.ActiveCount(),
				L1Snapshots:         arenaMgr.PinnedSnapshotIDs(),
				Fingerprint:         fp,
			}, 20*time.Second); err != nil && ctx.Err() == nil {
				slog.Warn("publish heartbeat", "node_id", *nodeID, "error", err)
			}
		}
		publish()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				publish()
			}
		}
	}()

	go func() {
		if err := httpSrv.Serve(httpLis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("HTTP serve", "error", err)
			os.Exit(1)
		}
	}()
	go func() {
		slog.Info("worker started", "grpc_address", grpcLis.Addr(), "http_address", httpLis.Addr(), "architecture", fp.Architecture, "cpu_profile", fp.CPUProfileHash)
		if err := grpcSrv.Serve(grpcLis); err != nil {
			slog.Error("grpc serve", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	grpcSrv.GracefulStop()
	_ = httpSrv.Close()
}

// The heartbeat is the sole writer. HTTP readiness reads the last result.
type carrierEgressProbe struct {
	ready atomic.Bool
	next  time.Time
}

func (p *carrierEgressProbe) available(ctx context.Context) bool {
	if time.Now().Before(p.next) {
		return p.ready.Load()
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err := egress.CheckRuntime(probeCtx)
	previous := p.ready.Swap(err == nil)
	if err != nil {
		if previous || p.next.IsZero() {
			slog.Warn("carrier egress runtime unavailable", "error", err)
		}
		p.next = time.Now().Add(5 * time.Second)
		return false
	}
	if !previous && !p.next.IsZero() {
		slog.Info("Carrier egress runtime recovered")
	}
	p.next = time.Now().Add(time.Minute)
	return true
}

func maintainCheckpointStorage(ctx context.Context, m *arena.Manager, scratch string) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		if err := capturework.Reap(ctx, scratch); err != nil && ctx.Err() == nil {
			slog.Warn("reclaim raw checkpoint directories", "error", err)
		}
		if err := m.ReclaimPageCache(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("reclaim downloaded pages", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
