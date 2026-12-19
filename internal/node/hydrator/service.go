package hydrator

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

// RuntimeDriver abstracts container swap & gVisor checkpoint operations inside a Carrier PodSandbox.
// Production uses CRIRuntimeDriver (containerd + kontinue-runsc); integration tests can plug LocalKtdDriver.
type RuntimeDriver interface {
	SwapAndStartSandboxContainer(ctx context.Context, opts SwapContainerOptions) (newContainerID string, ktdEndpoint string, err error)
	CheckpointSandboxContainer(ctx context.Context, containerID, rawOutputDir string) error
	StopSandboxContainer(ctx context.Context, slot protocol.CarrierSlot, activeContainerID string) error
}

type SwapContainerOptions struct {
	pinnedNetwork   *os.File
	ContainerID     string
	ExecutionID     int64
	LifecycleID     string
	Slot            protocol.CarrierSlot
	SandboxID       string
	BaseImage       string
	RestoreViewDir  string
	RestoreMode     string
	BootstrapToken  string
	AccessToken     string
	CPUMillis       int64
	MemoryBytes     int64
	RootfsLayerPath string
	Volumes         []protocol.VolumeMount
	VolumeRootDir   string
}

// RoutePublisher updates Redis route records with ExecutionID Lua fencing when a slot goes live.
type RoutePublisher interface {
	BeginNodeRecovery(context.Context, string) error
	ReportExecution(context.Context, protocol.RouteRecord, store.ExecutionReport) error
	PublishRoute(ctx context.Context, route protocol.RouteRecord) error
}

type activeSlotState struct {
	pagesLoaded      bool // gVisor confirmed this execution no longer needs its ArenaFS connection.
	restored         bool
	releaseMu        sync.Mutex
	recoveryDeadline time.Time
	ownership
}

type ServiceConfig struct {
	ArenaPressure          func() bool
	PreparedSnapshotID     string
	PreparedManifestDigest string
	PreparedGuests         int
	ActivationConcurrency  int
	Carriers               runtimeapi.RuntimeServiceClient
	NodeID                 string
	NodeIP                 string
	NodeGRPCAddr           string
	ScratchDir             string
	VolumeRootDir          string
	ShimAdminURL           string
	Fingerprint            protocol.CompatibilityFingerprint
	Arena                  *arena.Manager
	Driver                 RuntimeDriver
	Routes                 RoutePublisher
	KtdClient              *protocol.KtdClient

	CarrierWatcher *CarrierPodWatcher
}

// Service implements protocol.NodeControlServer on each worker node (kontinued).
type Service struct {
	retention      retentionCollector
	prepared       *preparedGuestPool
	shimClient     http.Client
	shimMappingURL string
	activations    *semaphore.Weighted
	cfg            ServiceConfig
	journal        ownershipJournal
	recoveryLimit  *semaphore.Weighted

	mu          sync.Mutex
	pendingCkpt map[string]*protocol.PrepareCheckpointRequest // keyed by verified runtime container ID
	activeSlots map[string]*activeSlotState                   // keyed by slotID
	byContainer map[string]*activeSlotState                   // keyed by activeContainerID
	results     map[string]*checkpointReceipt
}

func NewService(cfg ServiceConfig) *Service {
	if cfg.ActivationConcurrency <= 0 {
		cfg.ActivationConcurrency = DefaultActivationConcurrency
	}
	if cfg.KtdClient == nil {
		cfg.KtdClient = protocol.NewKtdClient(15 * time.Second)
	}
	if cfg.ScratchDir == "" {
		cfg.ScratchDir = filepath.Join(os.TempDir(), "kontinued-scratch")
	}
	if cfg.VolumeRootDir == "" {
		cfg.VolumeRootDir = "/var/lib/kontinue-volumes"
	}
	_ = os.MkdirAll(cfg.ScratchDir, 0o700)
	client := http.Client{Timeout: 2 * time.Second}
	mappingURL := cfg.ShimAdminURL + "/v1/shim/map-slot"
	if filepath.IsAbs(cfg.ShimAdminURL) {
		client.Transport = &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", cfg.ShimAdminURL)
			},
			MaxIdleConnsPerHost: cfg.ActivationConcurrency,
			IdleConnTimeout:     30 * time.Second,
		}
		mappingURL = "http://unix/v1/shim/map-slot"
	}
	svc := &Service{
		shimClient:     client,
		shimMappingURL: mappingURL,
		activations:    semaphore.NewWeighted(int64(cfg.ActivationConcurrency)),
		cfg:            cfg,
		recoveryLimit:  semaphore.NewWeighted(4),
		journal:        ownershipJournal(filepath.Join(cfg.ScratchDir, "ownership")),
		pendingCkpt:    make(map[string]*protocol.PrepareCheckpointRequest),
		activeSlots:    make(map[string]*activeSlotState),
		byContainer:    make(map[string]*activeSlotState),
		results:        make(map[string]*checkpointReceipt),
	}
	if cfg.PreparedGuests > 0 {
		svc.prepared = newPreparedGuestPool(svc, cfg.PreparedGuests)
	}
	return svc
}

func (s *Service) ActiveCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.activeSlots)
}

func (s *Service) ReviewCapturedChunks(ctx context.Context, req *protocol.CaptureReview) (*protocol.CaptureReviewResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !req.Valid() {
		return nil, status.Error(codes.InvalidArgument, "invalid capture review")
	}
	accepted := s.cfg.Arena != nil && s.cfg.Arena.AcceptCaptureReview(req)
	return &protocol.CaptureReviewResponse{Accepted: accepted}, nil
}

func (s *Service) PrewarmTemplate(ctx context.Context, req *protocol.PrewarmTemplateRequest) (*protocol.PrewarmTemplateResponse, error) {
	if s.cfg.ArenaPressure != nil && s.cfg.ArenaPressure() {
		return nil, status.Error(codes.ResourceExhausted, "worker arena cannot admit prewarming")
	}
	mf, err := s.cfg.Arena.ResolvePublishedManifest(ctx, req.SnapshotID, req.ManifestDigest)
	if err != nil {
		return nil, err
	}
	l1Path, err := s.cfg.Arena.PrewarmToL1Tmpfs(ctx, mf)
	if err != nil {
		return nil, err
	}
	return &protocol.PrewarmTemplateResponse{
		Ready:          true,
		LocalArenaPath: l1Path,
		BytesPinned:    mf.PagesImgTotalSize + mf.CheckpointImgSize,
	}, nil
}

func (s *Service) SetCarrierWatcher(w *CarrierPodWatcher) {
	w.cfg.IsClaimed = func(slotID, uid string) bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.activeSlots[slotID] != nil {
			return true
		}
		retired, err := s.journal.podRetired(uid)
		return retired || err != nil
	}
	_, standalone := s.cfg.Driver.(*GVisorSandboxDriver)
	w.cfg.ColdNetworkOnly = standalone && s.cfg.Carriers != nil
	if s.prepared != nil {
		w.cfg.Withdrawn = s.prepared.withdrawn
		w.cfg.PreparedSlot = s.prepared.lookupSlot
	}
	s.cfg.CarrierWatcher = w
}

func (s *Service) CheckLocalRestore(ctx context.Context, req *protocol.CheckLocalRestoreRequest) (*protocol.CheckLocalRestoreResponse, error) {
	if !protocol.ValidSnapshotID(req.SnapshotID) {
		return nil, status.Error(codes.InvalidArgument, "invalid snapshot ID")
	}
	available, err := s.cfg.Arena.CanRestoreLocally(ctx, req.SnapshotID)
	if err != nil {
		return nil, err
	}
	return &protocol.CheckLocalRestoreResponse{Available: available}, nil
}
