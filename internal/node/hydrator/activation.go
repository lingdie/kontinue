package hydrator

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/kontinue-sh/kontinue/internal/crishim"
	"github.com/kontinue-sh/kontinue/internal/egress"
	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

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
	if (req.Slot.NetworkReadyOnly || protected) && (!isStandalone || s.cfg.Carriers == nil) {
		return nil, status.Error(codes.FailedPrecondition, "network-only Carrier requires the standalone driver and CRI")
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
	st := &activeSlotState{ownership: ownership{
		RequestHash: requestHash,
		Fingerprint: s.cfg.Fingerprint,
		Version:     1,
		Phase:       preparing,
		Slot:        req.Slot,
		SandboxID:   req.SandboxID,
		ExecutionID: req.ExecutionID,
		LifecycleID: req.LifecycleID,
		ContainerID: "kt-" + rand.Text(),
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
	receipt, err := s.journal.previousRelease(&protocol.ReleaseSlotRequest{
		SlotID:      req.Slot.SlotID,
		SandboxID:   req.SandboxID,
		ExecutionID: req.ExecutionID,
		LifecycleID: req.LifecycleID,
	})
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
	// Reserve before confirming the physical Carrier. Receipt collection
	// cannot run between this CRI check and publishing a new durable claim.
	// After collection even a delayed cold activation must prove its Pod UID.
	if s.cfg.Carriers != nil {
		if err := s.confirmCarrier(ctx, req.Slot); err != nil {
			dropReservation()
			return nil, fmt.Errorf("confirm Carrier network: %w", err)
		}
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
		reply := &protocol.ActivateSlotResponse{
			RestoreViewCopiedBytes: &copiedBytes,
			SandboxID:              req.SandboxID,
			ExecutionID:            req.ExecutionID,
			ArenaTier:              arenaTier,
			RestoreMode:            restoreMode,
		}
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
	if req.DeferRoutePublication {
		// The API has persisted this assignment and the worker now owns a
		// durable claim. Losing the caller must not kill the restore wrapper
		// while runsc is still creating the guest. Release and replay wait on
		// releaseMu, and only the API can publish the route after its commit.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
	}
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
	// Notify kontinue-cri-shim so Kubelet PLEG sees expected io.kubernetes.container.hash.
	if err := s.mapSlot(ctx, st); err != nil {
		return nil, err
	}

	// Use Expect: 100-continue HeldInit to scrub identity, rotate token, inject tenant secrets, and thaw.
	entropy := make([]byte, 32)
	_, _ = rand.Read(entropy)
	if err := s.waitAndHeldInit(ctx, ktdEndpoint, bootstrapToken, protocol.InitPayload{
		SandboxID:         req.SandboxID,
		ExecutionID:       req.ExecutionID,
		LifecycleID:       req.LifecycleID,
		Hostname:          req.SandboxID,
		AccessToken:       req.AccessToken,
		EnvVars:           req.EnvVars,
		EntropySeed:       entropy,
		WallClockUnixNano: time.Now().UnixNano(),
		SkipThaw:          req.SkipThaw,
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
	raw, _ := json.Marshal(crishim.SlotMapping{
		PodSandboxID:          slot.PodSandboxID,
		PodNamespace:          slot.PodNamespace,
		PodName:               slot.PodName,
		PlaceholderID:         slot.PlaceholderID,
		ActiveContainerID:     st.ContainerID,
		ExpectedContainerHash: slot.ExpectedContainerHash,
		LogPath:               slot.LogPath,
	})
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
