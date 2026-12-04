package hydrator

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/kontinue-sh/kontinue/internal/capturework"
	"github.com/kontinue-sh/kontinue/internal/crishim"
	"github.com/kontinue-sh/kontinue/internal/egress"
	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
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
	// CarrierWatcher is optional; when set, ResyncIdleCarriers forces an immediate idle-pool sync.
	CarrierWatcher *CarrierPodWatcher
}

// Service implements protocol.NodeControlServer on each worker node (kontinued).
type Service struct {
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
		shimClient: client, shimMappingURL: mappingURL,
		activations: semaphore.NewWeighted(int64(cfg.ActivationConcurrency)), cfg: cfg,
		recoveryLimit: semaphore.NewWeighted(4),
		journal:       ownershipJournal(filepath.Join(cfg.ScratchDir, "ownership")),
		pendingCkpt:   make(map[string]*protocol.PrepareCheckpointRequest),
		activeSlots:   make(map[string]*activeSlotState),
		byContainer:   make(map[string]*activeSlotState),
		results:       make(map[string]*checkpointReceipt),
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

func (s *Service) PrepareCheckpoint(ctx context.Context, req *protocol.PrepareCheckpointRequest) (_ *protocol.PrepareCheckpointResponse, retErr error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinued", "hydrator.prepare_checkpoint",
		attribute.String(telemetry.AttrSandboxID, req.SandboxID),
		attribute.String(telemetry.AttrSnapshotID, req.TargetSnapshotID),
	)
	defer func() { telemetry.EndSpan(span, retErr) }()

	s.mu.Lock()
	st := s.activeSlots[req.SlotID]
	s.mu.Unlock()
	if st == nil {
		return nil, fmt.Errorf("unknown slot %s", req.SlotID)
	}
	st.releaseMu.Lock()
	defer st.releaseMu.Unlock()
	s.mu.Lock()
	current := s.byContainer[st.ContainerID] == st
	s.mu.Unlock()
	if !current || st.Phase != activeExecution || !matchesCheckpointOwner(st, req) {
		return nil, store.ErrStaleExecutionFence
	}
	if st.Slot.NetworkReadyOnly {
		if err := s.bindCheckpointPlaceholder(ctx, st); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	if pending := s.pendingCkpt[st.ContainerID]; pending != nil {
		pendingHash := checkpointRequestHash(pending)
		requestHash := checkpointRequestHash(req)
		if pendingHash != requestHash {
			completed := st.LastCheckpoint != nil && st.LastCheckpoint.RequestHash == pendingHash
			if !completed {
				s.mu.Unlock()
				return nil, status.Error(codes.Aborted, "another checkpoint is already in progress")
			}
		}
	}
	requestCopy := *req
	s.pendingCkpt[st.ContainerID] = &requestCopy
	s.mu.Unlock()
	return &protocol.PrepareCheckpointResponse{Accepted: true}, nil
}

// The standalone guest can serve on a confirmed Pod network before kubelet
// starts its placeholder. A native checkpoint needs the real CRI container ID.
func (s *Service) bindCheckpointPlaceholder(ctx context.Context, st *activeSlotState) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	slot := st.Slot
	if err := s.confirmCarrier(ctx, slot); err != nil {
		return err
	}
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		list, err := s.cfg.Carriers.ListContainers(ctx, &runtimeapi.ListContainersRequest{
			Filter: &runtimeapi.ContainerFilter{
				PodSandboxId: slot.PodSandboxID,
				State:        &runtimeapi.ContainerStateValue{State: runtimeapi.ContainerState_CONTAINER_RUNNING},
			},
		})
		if err != nil {
			return err
		}
		for _, container := range list.GetContainers() {
			if container.GetMetadata().GetName() != protocol.ContainerNameSandbox ||
				container.PodSandboxId != slot.PodSandboxID || container.Labels[protocol.K8sLabelPodUID] != slot.PodUID {
				continue
			}
			resp, err := s.cfg.Carriers.ContainerStatus(ctx, &runtimeapi.ContainerStatusRequest{ContainerId: container.Id})
			if err != nil {
				return err
			}
			criStatus := resp.GetStatus()
			if criStatus == nil || criStatus.State != runtimeapi.ContainerState_CONTAINER_RUNNING {
				continue
			}
			slot.PlaceholderID = container.Id
			slot.ExpectedContainerHash = container.Labels[protocol.K8sLabelContainerHash]
			slot.LogPath = criStatus.LogPath
			slot.NetworkReadyOnly = false
			next := st.ownership
			next.Slot = slot
			if err := s.mapSlot(ctx, &activeSlotState{ownership: next}); err != nil {
				return err
			}
			if err := s.journal.write(next, false); err != nil {
				return err
			}
			// Readers of the slot identity either hold releaseMu or s.mu.
			s.mu.Lock()
			st.Slot = slot
			s.mu.Unlock()
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for checkpoint placeholder: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

// ExecuteCheckpoint is invoked by kontinue-cri-shim when Kubelet's native POST /checkpoint/{ns}/{pod}/{ctr} arrives.
func (s *Service) ExecuteCheckpoint(ctx context.Context, req *protocol.ExecuteCheckpointRequest) (_ *protocol.ExecuteCheckpointResponse, retErr error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinued", "hydrator.execute_checkpoint",
		attribute.String("cri.container_id", req.ContainerID),
	)
	defer func() { telemetry.EndSpan(span, retErr) }()

	s.mu.Lock()
	active := s.byContainer[req.ContainerID]
	s.mu.Unlock()
	if active == nil {
		return nil, fmt.Errorf("unowned checkpoint container %s", req.ContainerID)
	}
	active.releaseMu.Lock()
	defer active.releaseMu.Unlock()
	s.mu.Lock()
	prep := s.pendingCkpt[req.ContainerID]
	current := s.byContainer[req.ContainerID] == active && active.Phase == activeExecution
	s.mu.Unlock()
	if !current {
		return nil, store.ErrStaleExecutionFence
	}

	if prep == nil {
		retErr = fmt.Errorf("no prepared checkpoint metadata found for container %s (%s/%s)", req.ContainerID, req.PodNamespace, req.PodName)
		return nil, retErr
	}
	span.SetAttributes(
		attribute.String(telemetry.AttrSandboxID, prep.SandboxID),
		attribute.String(telemetry.AttrSnapshotID, prep.TargetSnapshotID),
	)

	saved, err := s.replayCheckpoint(ctx, active, prep)
	if err != nil {
		return nil, err
	}
	if saved != nil {
		if req.KubeletLocation != "" {
			if err := s.cfg.Arena.WriteCheckpointDescriptor(req.KubeletLocation, &saved.Result.Manifest, saved.Result.ManifestURI); err != nil {
				return nil, err
			}
		}
		return &saved.Result, nil
	}
	if active.StagedCheckpoint != nil {
		return nil, fmt.Errorf("another checkpoint is awaiting publication: %w", store.ErrTransitionLocked)
	}
	// A replacement controller can adopt a running guest after its runtime
	// changes. Capture may only label new bytes with the launch identity.
	if !active.Fingerprint.CompatibleWith(s.cfg.Fingerprint) {
		return nil, status.Error(codes.FailedPrecondition, "worker fingerprint does not match the running execution")
	}
	raw, err := capturework.Begin(ctx, s.cfg.ScratchDir, prep.TargetSnapshotID)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := raw.Close(); err != nil {
			log.Printf("release raw checkpoint %s: %v", prep.TargetSnapshotID, err)
		}
	}()
	ctx = raw.Context(ctx)

	if exists, err := s.cfg.Arena.CheckpointManifestExists(ctx, prep.TargetSnapshotID); err != nil {
		return nil, err
	} else if exists {
		return nil, fmt.Errorf("snapshot %s already has a manifest without a matching receipt: %w", prep.TargetSnapshotID, store.ErrStaleExecutionFence)
	}
	ktdAddr := active.KtdEndpoint
	if ktdAddr == "" && prep.PodIP != "" {
		ktdAddr = prep.PodIP
		if _, _, err := net.SplitHostPort(ktdAddr); err != nil {
			ktdAddr = net.JoinHostPort(ktdAddr, fmt.Sprint(protocol.DefaultKtdPort))
		}
	}
	bootstrapTok := active.BootstrapToken
	if bootstrapTok == "" {
		bootstrapTok = prep.BootstrapToken
	}
	if ktdAddr == "" || bootstrapTok == "" || (prep.BootstrapToken != "" && prep.BootstrapToken != bootstrapTok) {
		return nil, status.Error(codes.FailedPrecondition, "guest checkpoint credentials are missing or differ from the execution")
	}

	// A canceled CRI request may have reached the guest. Keep cleanup bounded
	// and hold releaseMu until it finishes so the endpoint still belongs to us.
	thaw := func() error {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return s.cfg.KtdClient.Thaw(cleanupCtx, ktdAddr, bootstrapTok)
	}
	thawOnFailure := true
	defer func() {
		if retErr != nil && thawOnFailure && active.StagedCheckpoint == nil {
			if err := thaw(); err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("thaw after failed checkpoint: %w", err))
			}
		}
	}()
	frozen, err := s.cfg.KtdClient.Freeze(ctx, ktdAddr, bootstrapTok, protocol.FreezeRequest{
		Reason:              string(prep.Kind),
		DrainExternalTCP:    true,
		SyncFilesystems:     true,
		WaitInFlightTimeout: 3000,
	})
	if err != nil {
		return nil, fmt.Errorf("ktd pre-checkpoint freeze: %w", err)
	}
	if !frozen.Frozen || !frozen.Synced {
		return nil, errors.New("guest did not confirm checkpoint freeze and filesystem sync")
	}

	captureCtx, captureSpan := telemetry.StartSpan(ctx, "kontinued", "hydrator.driver_checkpoint", attribute.String(telemetry.AttrSnapshotID, prep.TargetSnapshotID))
	captureErr := s.cfg.Driver.CheckpointSandboxContainer(captureCtx, req.ContainerID, raw.Path())
	telemetry.EndSpan(captureSpan, captureErr)
	if captureErr != nil {
		return nil, fmt.Errorf("driver checkpoint container: %w", captureErr)
	}
	if prep.Kind != protocol.SnapshotKindSessionSuspend {
		if err := thaw(); err != nil {
			return nil, fmt.Errorf("resume guest after checkpoint capture: %w", err)
		}
		thawOnFailure = false
	}

	// Step 3: 2MiB Blake3 chunking + incremental diff against ParentSnapshotID + Kubelet tar descriptor!
	_, _, err = s.cfg.Arena.IngestRawCheckpoint(ctx, arena.IngestOptions{
		SnapshotID:       prep.TargetSnapshotID,
		Kind:             prep.Kind,
		TemplateID:       prep.TemplateID,
		BaseImage:        prep.BaseImage,
		ParentSnapshotID: prep.ParentSnapshotID,
		BootstrapToken:   bootstrapTok,
		RawCheckpointDir: raw.Path(),
		KubeletTarPath:   req.KubeletLocation,
		PinInL1Tmpfs:     prep.Kind == protocol.SnapshotKindGoldenTemplate,
		TraceHotPages:    prep.TraceHotPages,
		Fingerprint:      active.Fingerprint,
		BeforePublish: func(manifest *protocol.SnapshotManifest, uri string) error {
			next := active.ownership
			next.StagedCheckpoint = &checkpointReceipt{RequestHash: checkpointRequestHash(prep), Result: protocol.ExecuteCheckpointResponse{
				Manifest: *manifest, ManifestURI: uri, ArenaTier: arena.TierL2NVMe,
			}}
			if err := s.journal.write(next, false); err != nil {
				return err
			}
			active.StagedCheckpoint = next.StagedCheckpoint
			if err := raw.DiscardInput(); err != nil {
				log.Printf("discard staged raw checkpoint %s: %v", prep.TargetSnapshotID, err)
			}
			return nil
		},
	})
	if err != nil {
		retErr = err
		return nil, err
	}

	saved, err = s.commitCheckpoint(active)
	if err != nil {
		return nil, err
	}
	return &saved.Result, nil
}

func (s *Service) ActivateSlot(ctx context.Context, req *protocol.ActivateSlotRequest) (*protocol.ActivateSlotResponse, error) {
	if err := s.activations.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer s.activations.Release(1)
	return s.activateSlot(ctx, req)
}

func (s *Service) activateSlot(ctx context.Context, req *protocol.ActivateSlotRequest) (*protocol.ActivateSlotResponse, error) {
	if len(req.Volumes) > 0 {
		var storeID string
		if driver, ok := s.cfg.Driver.(*GVisorSandboxDriver); ok && driver.cfg.VolumeStore != nil {
			storeID = driver.cfg.VolumeStore.id
		}
		if storeID != req.VolumeStoreID {
			return nil, status.Error(codes.Unavailable, "requested volume store is unavailable on this worker")
		}
	}
	if err := req.EgressPolicy.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if req.RequireEgressPolicy || req.EgressPolicy != nil {
		if strings.TrimSpace(req.EgressTenant) == "" {
			return nil, status.Error(codes.InvalidArgument, "protected activation requires a tenant")
		}
		driver, ok := s.cfg.Driver.(*GVisorSandboxDriver)
		if !ok || driver.cfg.EgressPolicy == nil || s.cfg.Carriers == nil {
			return nil, status.Error(codes.Unavailable, "Carrier egress is unavailable on this worker")
		}
	}
	return s.hydrateSlot(ctx, req)
}

// hydrateSlot starts the guest, performs HeldInit and records the fenced result.
func (s *Service) hydrateSlot(ctx context.Context, req *protocol.ActivateSlotRequest) (_ *protocol.ActivateSlotResponse, retErr error) {
	start := time.Now()
	if s.prepared != nil {
		s.prepared.foreground.Add(1)
		defer s.prepared.finishActivation()
	}
	ctx, span := telemetry.StartSpan(ctx, "kontinued", "hydrator.hydrate_slot",
		attribute.String(telemetry.AttrSandboxID, req.SandboxID),
		attribute.String(telemetry.AttrSnapshotID, req.SnapshotID),
		attribute.Int64(telemetry.AttrExecutionID, req.ExecutionID),
		attribute.String(telemetry.AttrSlotID, req.Slot.SlotID),
	)
	defer func() { telemetry.EndSpan(span, retErr) }()

	var copiedBytes int64
	var viewDir string
	var rootfsLayerPath string
	arenaTier := "COLD_BOOT"
	restoreMode := req.RestoreMode
	if restoreMode == "" {
		if req.SnapshotID != "" {
			restoreMode = protocol.RestoreModeMemory
		} else {
			restoreMode = protocol.RestoreModeCold
		}
	}
	switch restoreMode {
	case protocol.RestoreModeCold:
		if req.SnapshotID != "" {
			return nil, status.Error(codes.InvalidArgument, "cold start cannot restore a snapshot")
		}
	case protocol.RestoreModeMemory, protocol.RestoreModeFilesystemOnly:
		if !protocol.ValidSnapshotID(req.SnapshotID) {
			return nil, status.Error(codes.InvalidArgument, "restore requires a valid snapshot ID")
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "unknown restore mode")
	}
	bootstrapToken := req.BootstrapToken
	baseImage := req.BaseImage

	if req.Slot.SlotID == "" || req.SandboxID == "" || req.ExecutionID <= 0 {
		return nil, fmt.Errorf("hydrate requires slot, sandbox and execution IDs")
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	requestHash := fmt.Sprintf("%x", sha256.Sum256(raw))
	standalone, isStandalone := s.cfg.Driver.(*GVisorSandboxDriver)
	protected := isStandalone && standalone.cfg.EgressPolicy != nil
	if req.Slot.NetworkReadyOnly || protected || req.SnapshotID != "" {
		// A replay can already have a terminal result, including loss of this Carrier.
		waitStart := time.Now()
		s.mu.Lock()
		wait := time.Since(waitStart)
		previous := s.activeSlots[req.Slot.SlotID]
		s.mu.Unlock()
		span.SetAttributes(attribute.Int64("hydrator.lookup_lock_wait_ns", wait.Nanoseconds()))
		if previous != nil {
			return s.replayHydration(ctx, previous, requestHash)
		}
	}
	if req.Slot.NetworkReadyOnly || protected {
		if !isStandalone || s.cfg.Carriers == nil {
			return nil, status.Error(codes.FailedPrecondition, "network-only Carrier requires the standalone driver and CRI")
		}
		if err := s.confirmCarrier(ctx, req.Slot); err != nil {
			return nil, fmt.Errorf("confirm Carrier network: %w", err)
		}
	}
	// An assignment can outlive the heartbeat or a runtime upgrade. Check the
	// manifest that will supply the artifacts before journaling a new owner.
	var mf *protocol.SnapshotManifest
	if req.SnapshotID != "" {
		mf, err = s.cfg.Arena.ResolvePublishedManifest(ctx, req.SnapshotID, req.ManifestDigest)
		if err != nil {
			return nil, status.Errorf(codes.Unavailable, "resolve restore manifest: %v", err)
		}
		switch restoreMode {
		case protocol.RestoreModeMemory:
			if !mf.IncludeMemory || !mf.Fingerprint.CompatibleWith(s.cfg.Fingerprint) {
				return nil, status.Error(codes.FailedPrecondition, "snapshot does not contain a compatible memory checkpoint for this worker")
			}
		case protocol.RestoreModeFilesystemOnly:
			if !mf.Fingerprint.SameArchitecture(s.cfg.Fingerprint) || !mf.HasFilesystemLayer() {
				return nil, status.Error(codes.FailedPrecondition, "snapshot does not contain a same-architecture filesystem layer for this worker")
			}
		}
	}
	st := &activeSlotState{ownership: ownership{RequestHash: requestHash, Fingerprint: s.cfg.Fingerprint,
		Version: 1, Phase: preparing, Slot: req.Slot, SandboxID: req.SandboxID,
		ExecutionID: req.ExecutionID, LifecycleID: req.LifecycleID, ContainerID: "kt-" + rand.Text(),
	}}
	if req.SnapshotID != "" && restoreMode == protocol.RestoreModeMemory {
		st.ViewID = "view-" + rand.Text()
	}
	st.releaseMu.Lock()
	defer st.releaseMu.Unlock()
	waitStart := time.Now()
	s.mu.Lock()
	claimAcquired := time.Now()
	if previous := s.activeSlots[req.Slot.SlotID]; previous != nil {
		s.mu.Unlock()
		return s.replayHydration(ctx, previous, requestHash)
	}
	if retired, err := s.journal.podRetired(req.Slot.PodUID); err != nil || retired {
		s.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return nil, status.Error(codes.FailedPrecondition, "Carrier Pod was retired")
	}
	receipt, err := s.journal.previousRelease(&protocol.ReleaseSlotRequest{SlotID: req.Slot.SlotID, SandboxID: req.SandboxID, ExecutionID: req.ExecutionID, LifecycleID: req.LifecycleID})
	if err != nil || receipt.Released {
		s.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return nil, status.Error(codes.FailedPrecondition, "execution was already released")
	}
	// Publish the in-memory reservation under the index lock. Operations on this
	// slot wait on releaseMu while the claim becomes durable. Other slots can
	// persist their own claims concurrently.
	s.activeSlots[req.Slot.SlotID] = st
	claimHeld := time.Since(claimAcquired)
	s.mu.Unlock()
	dropReservation := func() {
		s.mu.Lock()
		delete(s.activeSlots, req.Slot.SlotID)
		s.mu.Unlock()
	}
	var guest *preparedGuest
	if s.prepared != nil {
		guest, err = s.prepared.take(ctx, req.Slot.SlotID)
		if err != nil {
			dropReservation()
			return nil, err
		}
		if guest != nil && !guest.matches(req, restoreMode) {
			if err = s.discardPreparedGuest(ctx, guest); err != nil {
				s.prepared.putBack(guest, true)
				dropReservation()
				return nil, err
			}
			guest = nil
		}
	}
	if guest != nil {
		st.ContainerID = guest.record.ContainerID
		span.SetAttributes(attribute.Bool("hydrator.prepared_guest", true))
	}
	if mf != nil && restoreMode == protocol.RestoreModeMemory {
		if bootstrapToken == "" {
			bootstrapToken = mf.BootstrapToken
		}
		if baseImage == "" {
			baseImage = mf.BaseImage
		}
		if guest != nil {
			viewDir, st.View = guest.record.ViewPath, guest.record.View
		} else if isStandalone {
			viewDir, st.View, err = s.cfg.Arena.StagePinnedActivation(ctx, mf)
			if err != nil {
				dropReservation()
				return nil, fmt.Errorf("stage pinned activation: %w", err)
			}
		}
	}
	if bootstrapToken == "" {
		bootstrapToken = "kontinue-default-bootstrap-token"
	}
	st.BootstrapToken = bootstrapToken
	stageReply := func() *protocol.ActivateSlotResponse {
		reply := &protocol.ActivateSlotResponse{RestoreViewCopiedBytes: &copiedBytes,
			SandboxID: req.SandboxID, ExecutionID: req.ExecutionID, ArenaTier: arenaTier, RestoreMode: restoreMode}
		if isStandalone {
			st.KtdEndpoint = carrierGuestEndpoint(req.Slot.PodIP)
			reply.ContainerID, reply.PodIP = st.ContainerID, st.KtdEndpoint
			st.Activation = reply
		}
		return reply
	}
	pinnedClaim := viewDir != ""
	var activation *protocol.ActivateSlotResponse
	if pinnedClaim {
		// Nothing can launch before the single exclusive claim containing the
		// verified view, container ID and recovery reply has reached disk.
		st.ViewID, st.ViewPath = filepath.Base(viewDir), viewDir
		arenaTier = arena.TierL1Tmpfs
		activation = stageReply()
	}
	syncTimes, err := s.journal.writeMeasured(st.ownership, true)
	if err != nil {
		if !syncTimes.published {
			if guest != nil {
				s.prepared.putBack(guest, false)
			} else if pinnedClaim {
				err = errors.Join(err, s.cfg.Arena.ReleaseView(viewDir))
			}
			dropReservation()
		}
		if syncTimes.published && guest != nil {
			guest.closeNetwork()
		}
		return nil, fmt.Errorf("claim slot %s: %w", req.Slot.SlotID, err)
	}
	span.SetAttributes(
		attribute.Int64("hydrator.claim_lock_wait_ns", claimAcquired.Sub(waitStart).Nanoseconds()),
		attribute.Int64("hydrator.claim_lock_hold_ns", claimHeld.Nanoseconds()),
		attribute.Int64("hydrator.claim_file_sync_ns", syncTimes.file.Nanoseconds()),
		attribute.Int64("hydrator.claim_directory_sync_ns", syncTimes.directory.Nanoseconds()),
	)
	var pinned *os.File
	if protected {
		profiles, err := standalone.cfg.EgressPolicy.Get()
		var rules string
		if err == nil {
			rules, err = profiles.RulesForExecution(req.EgressTenant, req.EgressPolicy)
		}
		if err == nil {
			pinned, err = egress.Install(ctx, req.Slot.NetNSPath, req.Slot.PodIP, rules, standalone.cfg.UseHostNsenter)
		}
		if err != nil {
			// Stop any frozen guest before releasing its private view and claim.
			if guest != nil {
				defer guest.closeNetwork()
				if cleanErr := s.discardPreparedGuest(ctx, guest); cleanErr != nil {
					return nil, errors.Join(err, cleanErr)
				}
			} else if pinnedClaim {
				if releaseErr := s.cfg.Arena.ReleaseView(viewDir); releaseErr != nil {
					return nil, errors.Join(err, releaseErr)
				}
			}
			s.mu.Lock()
			removeErr := s.journal.remove(st.Slot.SlotID)
			if removeErr == nil {
				delete(s.activeSlots, st.Slot.SlotID)
			}
			s.mu.Unlock()
			if removeErr != nil {
				return nil, fmt.Errorf("release unstarted Carrier after egress failure: %w", errors.Join(err, removeErr))
			}
			return nil, status.Errorf(codes.Unavailable, "configure Carrier egress: %v", err)
		}
		defer pinned.Close()
	}
	if !pinnedClaim && req.SnapshotID != "" && restoreMode == protocol.RestoreModeMemory {
		viewDir, arenaTier, copiedBytes, err = s.cfg.Arena.PrepareRestoreView(ctx, mf, st.ViewID)
		if err == nil {
			st.ViewPath = viewDir
			st.View, err = s.cfg.Arena.DescribeView(viewDir)
		}
		if errors.Is(err, arena.ErrPageServerUnavailable) {
			st.Phase = retryingPageMount
			if cleanupErr := s.retryUnstartedMount(ctx, st); cleanupErr != nil {
				return nil, status.Errorf(codes.Unavailable, "retry ArenaFS preparation cleanup: %v", cleanupErr)
			}
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		if err != nil {
			retErr = fmt.Errorf("prepare restore view: %w", err)
			return nil, retErr
		}

	} else if req.SnapshotID != "" && restoreMode == protocol.RestoreModeFilesystemOnly {
		st.FilesystemRootfsDir = filepath.Join(s.cfg.ScratchDir, "rootfs-"+st.ContainerID)
		// Record the directory before extraction so a replacement daemon can clean it.
		if err := s.journal.write(st.ownership, false); err != nil {
			return nil, err
		}
		rootfsLayerPath, err = s.cfg.Arena.StageFilesystemLayer(ctx, mf, st.FilesystemRootfsDir)
		if err != nil {
			retErr = fmt.Errorf("prepare filesystem restore: %w", err)
			return nil, retErr
		}
	}
	if !pinnedClaim {
		activation = stageReply()
		if err := s.journal.write(st.ownership, false); err != nil {
			return nil, err
		}
	}

	opts := SwapContainerOptions{
		pinnedNetwork:   pinned,
		ContainerID:     st.ContainerID,
		ExecutionID:     req.ExecutionID,
		LifecycleID:     req.LifecycleID,
		Slot:            req.Slot,
		SandboxID:       req.SandboxID,
		BaseImage:       baseImage,
		RestoreViewDir:  viewDir,
		RestoreMode:     restoreMode,
		BootstrapToken:  bootstrapToken,
		AccessToken:     req.AccessToken,
		CPUMillis:       req.CPUMillis,
		MemoryBytes:     req.MemoryBytes,
		RootfsLayerPath: rootfsLayerPath,
		Volumes:         req.Volumes,
		VolumeRootDir:   s.cfg.VolumeRootDir,
	}
	var newCID, ktdEndpoint string
	if guest != nil {
		newCID, ktdEndpoint, err = standalone.bindPreparedGuest(guest, opts)
		guest.closeNetwork()
	} else {
		newCID, ktdEndpoint, err = s.cfg.Driver.SwapAndStartSandboxContainer(ctx, opts)
	}
	if err != nil {
		if errors.Is(err, errVolumeMountUnavailable) {
			st.Phase = retryingVolumeMount
			if cleanupErr := s.retryUnstartedMount(ctx, st); cleanupErr != nil {
				return nil, fmt.Errorf("release failed volume activation: %w", cleanupErr)
			}
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		retErr = fmt.Errorf("swap carrier container: %w", err)
		return nil, retErr
	}

	if ktdEndpoint == "" && req.Slot.PodIP != "" {
		ktdEndpoint = carrierGuestEndpoint(req.Slot.PodIP)
	}
	if st.Activation == nil || newCID != st.ContainerID || ktdEndpoint != st.KtdEndpoint {
		st.ContainerID, st.KtdEndpoint = newCID, ktdEndpoint
		activation.ContainerID, activation.PodIP = newCID, ktdEndpoint
		st.Activation = activation
		if err := s.journal.write(st.ownership, false); err != nil {
			return nil, err
		}
	}
	// Notify kontinue-cri-shim so Kubelet PLEG sees expected io.kubernetes.container.hash!
	if err := s.mapSlot(ctx, st); err != nil {
		return nil, err
	}

	// Perform E2B-style Expect: 100-continue HeldInit to scrub identity, rotate token, inject tenant secrets, and thaw!
	entropy := make([]byte, 32)
	_, _ = rand.Read(entropy)
	if err := s.waitAndHeldInit(ctx, ktdEndpoint, bootstrapToken, protocol.InitPayload{
		SandboxID:      req.SandboxID,
		ExecutionID:    req.ExecutionID,
		LifecycleID:    req.LifecycleID,
		Hostname:       req.SandboxID,
		AccessToken:    req.AccessToken,
		EnvVars:        req.EnvVars,
		EntropySeed:    entropy,
		WallClockUnixN: time.Now().UnixNano(),
		SkipThaw:       req.SkipThaw,
	}); err != nil {
		retErr = fmt.Errorf("post-restore HeldInit failed: %w", err)
		return nil, retErr
	}

	result := *st.Activation
	result.DurationMs = time.Since(start).Milliseconds()
	if err := s.commitActivation(st, &result); err != nil {
		return nil, err
	}
	waitStart = time.Now()
	s.mu.Lock()
	indexWait := time.Since(waitStart)
	s.byContainer[newCID] = st
	s.mu.Unlock()
	span.SetAttributes(attribute.Int64("hydrator.index_lock_wait_ns", indexWait.Nanoseconds()))

	if s.cfg.Routes != nil && !req.SkipThaw {
		r := st.route(s.cfg)
		r.OwnerKey = store.OwnerKey(r)
		if err := s.cfg.Routes.ReportExecution(ctx, r, store.ExecutionReport{State: store.OwnerReady}); err != nil {
			return nil, err
		}
		if !req.DeferRoutePublication {
			if err := s.cfg.Routes.PublishRoute(ctx, r); err != nil {
				retErr = fmt.Errorf("publish fenced route: %w", err)
				return nil, retErr
			}
		}
	}

	span.SetAttributes(attribute.String(telemetry.AttrArenaTier, arenaTier))
	return st.Activation, nil
}

func carrierGuestEndpoint(ip string) string {
	return net.JoinHostPort(ip, fmt.Sprint(protocol.DefaultKtdPort))
}

func (s *Service) commitActivation(st *activeSlotState, result *protocol.ActivateSlotResponse) error {
	next := st.ownership
	next.Phase, next.Activation = activeExecution, result
	if err := s.journal.write(next, false); err != nil {
		return err
	}
	st.Phase, st.Activation = next.Phase, next.Activation
	return nil
}

// An ambiguous RPC reply must carry the original result on retry. A replay
// never thaws the guest or reopens a route that suspend may have drained.
func (s *Service) replayHydration(ctx context.Context, st *activeSlotState, requestHash string) (*protocol.ActivateSlotResponse, error) {
	st.releaseMu.Lock()
	defer st.releaseMu.Unlock()
	if st.RequestHash != requestHash || st.Phase == releasing {
		return nil, status.Error(codes.FailedPrecondition, "slot ownership conflicts with activation")
	}
	if st.Phase == retryingVolumeMount || st.Phase == retryingPageMount {
		if err := s.retryUnstartedMount(ctx, st); err != nil {
			return nil, status.Errorf(codes.Unavailable, "retry sandbox mount cleanup: %v", err)
		}
		return nil, status.Error(codes.Unavailable, "retry sandbox mount preparation")
	}
	if st.Phase == lost {
		return nil, status.Errorf(codes.FailedPrecondition, "activation failed: %s", st.FailureReason)
	}
	s.mu.Lock()
	verified := s.activeSlots[st.Slot.SlotID] == st && s.byContainer[st.ContainerID] == st
	s.mu.Unlock()
	if !verified || st.Phase != activeExecution || st.Activation == nil {
		return nil, status.Error(codes.Unavailable, "activation awaits reconciliation")
	}
	if st.Slot.NetworkReadyOnly {
		if err := s.confirmCarrier(ctx, st.Slot); err != nil {
			return nil, fmt.Errorf("confirm cold Carrier network: %w", err)
		}
	}
	if err := s.report(ctx, st, store.OwnerReady); err != nil {
		return nil, err
	}
	return st.Activation, nil
}

func (s *Service) ReleaseSlot(ctx context.Context, req *protocol.ReleaseSlotRequest) (*protocol.ReleaseSlotResponse, error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinued", "hydrator.release_slot",
		attribute.String(telemetry.AttrSandboxID, req.SandboxID),
		attribute.String(telemetry.AttrSlotID, req.SlotID),
	)
	defer telemetry.EndSpan(span, nil)

	if req.SlotID == "" || req.SandboxID == "" || req.ExecutionID <= 0 {
		return nil, fmt.Errorf("release requires slot, sandbox and execution IDs")
	}
	s.mu.Lock()
	st := s.activeSlots[req.SlotID]
	if st == nil || st.SandboxID != req.SandboxID || st.ExecutionID != req.ExecutionID || (req.LifecycleID != "" && req.LifecycleID != st.LifecycleID) {
		defer s.mu.Unlock()
		return s.releaseUnowned(req, st)
	}
	s.mu.Unlock()

	st.releaseMu.Lock()
	defer st.releaseMu.Unlock()
	s.mu.Lock()
	current := s.activeSlots[req.SlotID]
	if current != st {
		defer s.mu.Unlock()
		return s.releaseUnowned(req, current)
	}
	s.mu.Unlock()
	// A crash can leave both the receipt and the claim. Only an exact match
	// can retire the claim without running teardown again.
	if st.Phase == releasing && req.LifecycleID == st.LifecycleID {
		receipt, err := s.journal.previousRelease(req)
		if err != nil {
			return nil, err
		}
		if receipt.Released {
			if receipt.PodUID != st.Slot.PodUID {
				return nil, fmt.Errorf("release receipt Pod UID does not match slot %s", st.Slot.SlotID)
			}
			return s.finishRelease(st, receipt)
		}
	}
	if s.cfg.Routes != nil {
		if err := s.cfg.Routes.ReportExecution(ctx, st.route(s.cfg), store.ExecutionReport{State: store.OwnerChecking}); err != nil {
			return nil, err
		}
	}
	if st.restored {
		if st.FailureReason == errWrongOwner.Error() {
			return nil, errWrongOwner
		}
		inspector, ok := s.cfg.Driver.(runtimeInspector)
		if !ok {
			return nil, fmt.Errorf("cannot confirm runtime ownership")
		}
		if err := inspector.inspectInstance(ctx, st.ownership); err != nil && !errors.Is(err, errInstanceLost) {
			return nil, err
		}

	}
	st.Phase = releasing
	st.ReleaseTainted = !req.ReuseSlot
	if err := s.journal.write(st.ownership, false); err != nil {
		return nil, err
	}
	return s.finishReleaseAttempt(ctx, st, s.journal.receipt(req))
}

func (s *Service) finishInterruptedRelease(ctx context.Context, st *activeSlotState) error {
	req := &protocol.ReleaseSlotRequest{SlotID: st.Slot.SlotID, SandboxID: st.SandboxID, ExecutionID: st.ExecutionID, LifecycleID: st.LifecycleID}
	receipt, err := s.journal.previousRelease(req)
	if err != nil {
		return err
	}
	if receipt.Released {
		if receipt.PodUID != st.Slot.PodUID {
			return fmt.Errorf("release receipt Pod UID does not match slot %s", st.Slot.SlotID)
		}
	} else {
		receipt, err = s.persistReleaseReceipt(ctx, st, s.journal.receipt(req))
		if err != nil {
			return err
		}
	}
	st.FailureReason = "node recovered an interrupted release"
	if err := s.report(ctx, st, store.OwnerFailed); err != nil {
		return err
	}
	_, err = s.finishRelease(st, receipt)
	return err
}

func (s *Service) finishReleaseAttempt(ctx context.Context, st *activeSlotState, receiptPath string) (*protocol.ReleaseSlotResponse, error) {
	response, err := s.persistReleaseReceipt(ctx, st, receiptPath)
	if err != nil {
		return nil, err
	}
	return s.finishRelease(st, response)
}

func (s *Service) releaseExecutionResources(ctx context.Context, st *activeSlotState) error {
	if err := s.cfg.Driver.StopSandboxContainer(ctx, st.Slot, st.ContainerID); err != nil {
		return err
	}
	if st.ViewID != "" && (st.restored || st.ViewPath == "") {
		if err := s.cfg.Arena.ConfirmReleaseView(st.ViewID, st.ViewPath, st.View); err != nil {
			return err
		}
	} else if st.ViewPath != "" {
		if err := s.cfg.Arena.ReleaseView(st.ViewPath); err != nil {
			return err
		}
	}
	if strings.HasPrefix(st.ContainerID, preparedIDPrefix) {
		if err := s.forgetPreparedGuest(st.ContainerID); err != nil {
			return err
		}
	}
	if st.FilesystemRootfsDir != "" {
		if err := os.RemoveAll(st.FilesystemRootfsDir); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) persistReleaseReceipt(ctx context.Context, st *activeSlotState, receiptPath string) (*protocol.ReleaseSlotResponse, error) {
	if err := s.releaseExecutionResources(ctx, st); err != nil {
		return nil, err
	}
	response := &protocol.ReleaseSlotResponse{Released: true, Tainted: st.ReleaseTainted, PodUID: st.Slot.PodUID}
	if err := s.journal.recordRelease(receiptPath, response); err != nil {
		return nil, err
	}
	return response, nil
}

// finishRelease runs under st.releaseMu after the release receipt is persisted.
func (s *Service) finishRelease(st *activeSlotState, receipt *protocol.ReleaseSlotResponse) (*protocol.ReleaseSlotResponse, error) {
	if err := s.journal.fenceReceipt(receipt); err != nil {
		return nil, err
	}
	if err := s.journal.remove(st.Slot.SlotID); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if st.LastCheckpoint != nil {
		delete(s.results, st.LastCheckpoint.Result.Manifest.SnapshotID)
	}
	if s.activeSlots[st.Slot.SlotID] == st {
		delete(s.activeSlots, st.Slot.SlotID)
	}
	if s.byContainer[st.ContainerID] == st {
		delete(s.byContainer, st.ContainerID)
		delete(s.pendingCkpt, st.ContainerID)
	}
	s.mu.Unlock()
	return receipt, nil
}

func (s *Service) PrewarmTemplate(ctx context.Context, req *protocol.PrewarmTemplateRequest) (*protocol.PrewarmTemplateResponse, error) {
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

func checkpointRequestHash(req *protocol.PrepareCheckpointRequest) string {
	raw, _ := json.Marshal(req)
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

func (s *Service) GetLatestSnapshotResult(ctx context.Context, req *protocol.GetLatestSnapshotResultRequest) (*protocol.GetLatestSnapshotResultResponse, error) {
	if req.Expected != nil && req.Expected.TargetSnapshotID != req.SnapshotID {
		return nil, store.ErrStaleExecutionFence
	}
	s.mu.Lock()
	res := s.results[req.SnapshotID]
	s.mu.Unlock()
	if res == nil && req.Expected != nil {
		var err error
		res, err = s.recoverCheckpointResult(ctx, req.Expected)
		if err != nil {
			return nil, err
		}
	}
	if res == nil {
		return &protocol.GetLatestSnapshotResultResponse{Found: false}, nil
	}
	if req.Expected != nil && checkpointRequestHash(req.Expected) != res.RequestHash {
		return nil, store.ErrStaleExecutionFence
	}
	return &protocol.GetLatestSnapshotResultResponse{
		Found:       true,
		Manifest:    res.Result.Manifest,
		ManifestURI: res.Result.ManifestURI,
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

func (s *Service) ResyncIdleCarriers(ctx context.Context, _ *protocol.ResyncIdleCarriersRequest) (*protocol.ResyncIdleCarriersResponse, error) {
	if s.cfg.CarrierWatcher != nil {
		s.cfg.CarrierWatcher.ForceSync(ctx)
	}
	return &protocol.ResyncIdleCarriersResponse{Synced: true}, nil
}

func (s *Service) waitAndHeldInit(ctx context.Context, ktdEndpoint, bootstrapToken string, payload protocol.InitPayload) error {
	deadline := time.Now().Add(8 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		_, err := s.cfg.KtdClient.HeldInit(ctx, ktdEndpoint, bootstrapToken, payload)
		if err == nil {
			return nil
		}
		lastErr = err
		time.Sleep(15 * time.Millisecond)
	}
	return lastErr
}

func (s *Service) mapSlot(ctx context.Context, st *activeSlotState) error {
	if s.cfg.ShimAdminURL == "" || st.Slot.NetworkReadyOnly {
		return nil
	}
	slot := st.Slot
	raw, _ := json.Marshal(crishim.SlotMapping{PodSandboxID: slot.PodSandboxID, PodNamespace: slot.PodNamespace, PodName: slot.PodName, PlaceholderID: slot.PlaceholderID, ActiveContainerID: st.ContainerID, ExpectedContainerHash: slot.ExpectedContainerHash, LogPath: slot.LogPath})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.shimMappingURL, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.shimClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("map carrier with CRI shim: HTTP %d", resp.StatusCode)
	}
	return nil
}

func ktdEndpointHost(endpoint, fallbackIP string) string {
	if endpoint == "" {
		return fallbackIP
	}
	if h, p, err := net.SplitHostPort(endpoint); err == nil && h != "" {
		if p == fmt.Sprintf("%d", protocol.DefaultKtdPort) {
			return h
		}
		return endpoint
	}
	return endpoint
}

// CRIRuntimeDriver implements RuntimeDriver against real containerd CRI + kontinue-runsc / gVisor.
type CRIRuntimeDriver struct {
	runtimeClient runtimeapi.RuntimeServiceClient
	imageClient   runtimeapi.ImageServiceClient
	runscBin      string
	runscRoot     string
	volumeRootDir string
}

func NewCRIRuntimeDriver(rt runtimeapi.RuntimeServiceClient, img runtimeapi.ImageServiceClient, runscBin, runscRoot string) *CRIRuntimeDriver {
	if runscBin == "" {
		runscBin = "/usr/local/bin/kontinue-runsc"
	}
	if runscRoot == "" {
		runscRoot = "/run/containerd/runsc/k8s.io"
	}
	return &CRIRuntimeDriver{
		runtimeClient: rt,
		imageClient:   img,
		runscBin:      runscBin,
		runscRoot:     runscRoot,
		volumeRootDir: os.Getenv("KONTINUE_VOLUME_ROOT"),
	}
}

func (d *CRIRuntimeDriver) SwapAndStartSandboxContainer(ctx context.Context, opts SwapContainerOptions) (string, string, error) {
	if opts.RestoreMode == protocol.RestoreModeFilesystemOnly {
		return "", "", status.Error(codes.FailedPrecondition, "CRI driver cannot apply a filesystem restore layer")
	}
	if opts.BaseImage != "" {
		_, _ = d.imageClient.PullImage(ctx, &runtimeapi.PullImageRequest{
			Image: &runtimeapi.ImageSpec{Image: opts.BaseImage},
		})
	}
	if opts.Slot.PlaceholderID != "" {
		if err := stopAndRemoveContainer(ctx, d.runtimeClient, opts.Slot.PlaceholderID, 1); err != nil {
			return "", "", fmt.Errorf("remove placeholder container %s: %w", opts.Slot.PlaceholderID, err)
		}
	}

	labels := map[string]string{
		protocol.K8sLabelPodName:       opts.Slot.PodName,
		protocol.K8sLabelPodNamespace:  opts.Slot.PodNamespace,
		protocol.K8sLabelPodUID:        opts.Slot.PodUID,
		protocol.K8sLabelContainerName: protocol.ContainerNameSandbox,
	}
	if opts.Slot.ExpectedContainerHash != "" {
		labels[protocol.K8sLabelContainerHash] = opts.Slot.ExpectedContainerHash
	}
	volumeRoot := opts.VolumeRootDir
	if volumeRoot == "" {
		volumeRoot = d.volumeRootDir
	}
	var mounts []*runtimeapi.Mount
	for _, volume := range opts.Volumes {
		hostPath, err := prepareVolume(volumeRoot, volume)
		if err != nil {
			return "", "", err
		}
		mounts = append(mounts, &runtimeapi.Mount{HostPath: hostPath, ContainerPath: volume.MountPath, Readonly: volume.ReadOnly})
	}

	annotations := telemetry.InjectAnnotations(ctx, map[string]string{
		protocol.AnnotationSandboxID: opts.SandboxID,
	})
	if opts.RestoreViewDir != "" && opts.RestoreMode == protocol.RestoreModeMemory {
		annotations[protocol.GVisorAnnotationRestoreHostPath] = opts.RestoreViewDir
		annotations[protocol.GVisorAnnotationRestoreDirect] = "false"
	}

	createResp, err := d.runtimeClient.CreateContainer(ctx, &runtimeapi.CreateContainerRequest{
		PodSandboxId: opts.Slot.PodSandboxID,
		Config: &runtimeapi.ContainerConfig{
			Metadata:    &runtimeapi.ContainerMetadata{Name: protocol.ContainerNameSandbox, Attempt: 1},
			Image:       &runtimeapi.ImageSpec{Image: opts.BaseImage},
			Labels:      labels,
			Annotations: annotations,
			LogPath:     opts.Slot.LogPath,
			Mounts:      mounts,
			Envs: []*runtimeapi.KeyValue{
				{Key: "KTD_BOOTSTRAP_TOKEN", Value: opts.BootstrapToken},
				{Key: "KTD_INITIAL_ACCESS_TOKEN", Value: opts.AccessToken},
				{Key: "SANDBOX_ID", Value: opts.SandboxID},
			},
		},
		SandboxConfig: &runtimeapi.PodSandboxConfig{
			Metadata: &runtimeapi.PodSandboxMetadata{
				Name:      opts.Slot.PodName,
				Namespace: opts.Slot.PodNamespace,
				Uid:       opts.Slot.PodUID,
			},
		},
	})
	if err != nil {
		return "", "", err
	}

	if _, err := d.runtimeClient.StartContainer(ctx, &runtimeapi.StartContainerRequest{
		ContainerId: createResp.ContainerId,
	}); err != nil {
		return "", "", err
	}
	return createResp.ContainerId, fmt.Sprintf("%s:%d", opts.Slot.PodIP, protocol.DefaultKtdPort), nil
}

func (d *CRIRuntimeDriver) CheckpointSandboxContainer(ctx context.Context, containerID, rawOutputDir string) error {
	if err := os.MkdirAll(rawOutputDir, 0o700); err != nil {
		return err
	}
	args := []string{"--root=" + d.runscRoot, "checkpoint", "--compression=none", "--image-path=" + rawOutputDir, "--leave-running", containerID}

	cmd := exec.CommandContext(ctx, d.runscBin, args...)
	capturework.Inherit(ctx, cmd)
	cmd.Env = telemetry.InjectEnv(ctx, os.Environ())
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("runsc checkpoint %s: %w (%s)", containerID, err, string(out))
	}
	return nil
}

func (d *CRIRuntimeDriver) StopSandboxContainer(ctx context.Context, _ protocol.CarrierSlot, activeContainerID string) error {
	if activeContainerID == "" {
		return nil
	}
	return stopAndRemoveContainer(ctx, d.runtimeClient, activeContainerID, 2)
}

func stopAndRemoveContainer(ctx context.Context, runtimeClient runtimeapi.RuntimeServiceClient, containerID string, timeout int64) error {
	if _, err := runtimeClient.StopContainer(ctx, &runtimeapi.StopContainerRequest{ContainerId: containerID, Timeout: timeout}); err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("stop container %s: %w", containerID, err)
	}
	if _, err := runtimeClient.RemoveContainer(ctx, &runtimeapi.RemoveContainerRequest{ContainerId: containerID}); err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("remove container %s: %w", containerID, err)
	}
	return nil
}
