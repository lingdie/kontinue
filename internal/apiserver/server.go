package apiserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/kontinue-sh/kontinue/internal/config"
	"github.com/kontinue-sh/kontinue/internal/health"
	"github.com/kontinue-sh/kontinue/internal/noderpc"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"golang.org/x/sync/semaphore"

	"google.golang.org/grpc"
)

type ServerConfig struct {
	VolumeStoreID       string
	RequireEgressPolicy bool
	MaxForkChildren     int
	ForkParallelism     int
	NodeRPC             *noderpc.Identity
	TraceCredentials    telemetry.OperatorCredentials
	TenantKeys          TenantKeys
	TenantKeyFile       *config.ProjectedFile[TenantKeys]
	FileURLKeyFile      *config.ProjectedFile[config.SecretList]
	Meta                store.MetadataStore
	Catalog             store.RuntimeCatalog
	Placement           *PlacementEngine
	Replenisher         *CarrierPoolReplenisher
	Kubelet             KubeletCheckpointer
	Recorder            *telemetry.FlightRecorder
	SandboxDom          string
	ReuseSlots          bool
	// CAS enables physical orphan chunk / artifact deletion during snapshot GC sweeps.
	CAS interface {
		GetManifest(ctx context.Context, snapshotID string) (*protocol.SnapshotManifest, error)
		DeleteBlob(ctx context.Context, key string) error
	}
}

// Server implements kontinue-apiserver's synchronous REST lifecycle API, idle evictor, and snapshot GC.
type Server struct {
	deletes          sync.Map // sandbox ID -> completion signal only, never credentials or results
	allocations      sync.Map
	activationOffers workerOffers
	forkWorkers      *semaphore.Weighted
	cfg              ServerConfig
	ktdClient        *protocol.KtdClient
	mux              *http.ServeMux
	nodeConnMu       sync.Mutex
	nodeConns        map[workerEndpoint]*grpc.ClientConn
	webhookClient    *http.Client
	webhookWake      chan struct{}
}

func NewServer(cfg ServerConfig) *Server {
	if cfg.MaxForkChildren <= 0 {
		cfg.MaxForkChildren = DefaultMaxForkChildren
	}
	if cfg.ForkParallelism <= 0 {
		cfg.ForkParallelism = DefaultForkParallelism
	}
	if cfg.SandboxDom == "" {
		cfg.SandboxDom = "sandbox.local"
	}
	if cfg.Placement == nil {
		var cold ColdSlotAllocator
		if cfg.Replenisher != nil {
			cold = cfg.Replenisher
		}
		cfg.Placement = NewPlacementEngine(cfg.Catalog, cold)
	}
	s := &Server{
		forkWorkers: semaphore.NewWeighted(int64(cfg.ForkParallelism)),
		cfg:         cfg,
		ktdClient:   protocol.NewKtdClient(30 * time.Second),
		mux:         http.NewServeMux(),
		nodeConns:   make(map[workerEndpoint]*grpc.ClientConn),
		webhookWake: make(chan struct{}, 4),
		webhookClient: &http.Client{
			Timeout:       10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	s.registerRoutes()
	return s
}

func (s *Server) Handler() http.Handler {
	return telemetry.HTTPMiddleware("kontinue-apiserver", s.mux)
}

func (s *Server) Close() {
	s.nodeConnMu.Lock()
	defer s.nodeConnMu.Unlock()
	for _, cc := range s.nodeConns {
		_ = cc.Close()
	}
}

func (s *Server) registerRoutes() {
	checks := []func(context.Context) error{s.cfg.Meta.Ping, s.cfg.Catalog.Ping}
	if s.cfg.TenantKeyFile != nil {
		checks = append(checks, func(context.Context) error { _, err := s.cfg.TenantKeyFile.Get(); return err })
	}
	if s.cfg.FileURLKeyFile != nil {
		checks = append(checks, func(context.Context) error { _, err := s.signingKeys(); return err })
	}
	s.mux.HandleFunc("GET /readyz", health.Readiness(checks...))
	s.mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	s.mux.HandleFunc("/metrics", s.metrics)
	s.mux.Handle("/v1/dashboard", s.tenantHandler(http.HandlerFunc(s.handleDashboard)))
	s.mux.HandleFunc("POST /internal/gateway/sandboxes/{id}/{action}", s.gatewayAction)
	s.mux.HandleFunc(protocol.PathCarrierMetrics, s.cfg.TraceCredentials.Protect(s.carrierMetrics))
	s.mux.HandleFunc(protocol.PathDebugTraces, s.cfg.TraceCredentials.Handler(s.cfg.Recorder))
	s.mux.Handle("/v1/templates", s.tenantHandler(http.HandlerFunc(s.handleTemplates)))
	s.mux.Handle("/v1/templates/", s.tenantHandler(http.HandlerFunc(s.handleTemplateByID)))
	s.mux.Handle("/v1/sandboxes", s.tenantHandler(http.HandlerFunc(s.handleSandboxes)))
	s.mux.Handle("/v1/sandboxes/", s.tenantHandler(http.HandlerFunc(s.handleSandboxActions)))
	s.mux.Handle("/v1/snapshots", s.tenantHandler(http.HandlerFunc(s.handleSnapshots)))
	s.mux.Handle("/v1/snapshots/", s.tenantHandler(http.HandlerFunc(s.handleSnapshotByID)))
	s.mux.Handle("/v1/volumes", s.tenantHandler(http.HandlerFunc(s.handleVolumes)))
	s.mux.Handle("/v1/volumes/", s.tenantHandler(http.HandlerFunc(s.handleVolumeByID)))
	s.mux.Handle("/v1/webhooks", s.tenantHandler(http.HandlerFunc(s.handleWebhooks)))
	s.mux.Handle("/v1/webhooks/", s.tenantHandler(http.HandlerFunc(s.handleWebhookByID)))
}

func randHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
