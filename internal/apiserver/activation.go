package apiserver

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var errActivationAdvanced = errors.New("execution advanced during placement")

// Bind activation to the durable sandbox owner, including on reconciliation.
func bindActivationOwner(req *protocol.ActivateSlotRequest, owner string, required bool) {
	if owner == "" {
		owner = localTenant
	}
	req.EgressTenant = owner
	req.RequireEgressPolicy = required
}

type activationLock struct {
	release func()
}

func (l *activationLock) close() {
	if l.release != nil {
		l.release()
		l.release = nil
	}
}

func (s *Server) lockActivation(ctx context.Context, sandboxID string) (*activationLock, error) {
	release, err := s.lockExecution(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	return &activationLock{release: release}, nil
}

// A concurrent caller or reconciler can finish the same operation first.
func (s *Server) relockActivation(ctx context.Context, id string, lock *activationLock) (retErr error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "apiserver.reacquire_activation_lock")
	defer func() { telemetry.EndSpan(span, retErr) }()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		release, err := s.lockExecution(ctx, id)
		if !errors.Is(err, store.ErrTransitionLocked) {
			if err == nil {
				lock.release = release
			}
			return err
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Resolve using the sandbox owner: reconciliation and gateway resume do not
// carry a tenant principal. The node only receives physical directory names.
func (s *Server) runtimeVolumeMounts(ctx context.Context, sb *store.SandboxRecord) ([]protocol.VolumeMount, error) {
	mounts := slices.Clone(sb.Volumes)
	for i, mount := range mounts {
		if !mount.Valid() {
			return nil, errInvalidVolumeMount
		}
		v, err := s.cfg.Meta.GetVolume(ctx, mount.VolumeID)
		if err != nil {
			return nil, err
		}
		if !v.OwnedBy(sb.TenantID) {
			return nil, store.ErrNotFound
		}
		if v.StorageID != "" {
			mounts[i].VolumeID = v.StorageID
		}
	}
	return mounts, nil
}

func (s *Server) checkLocalRestore(ctx context.Context, node protocol.NodeHeartbeat, snapshot string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	client, err := s.nodeClient(ctx, node.NodeID, node.GRPCAddr)
	if err != nil {
		return false, err
	}
	result, err := client.CheckLocalRestore(ctx, &protocol.CheckLocalRestoreRequest{SnapshotID: snapshot})
	if err != nil {
		return false, err
	}
	return result.Available, nil
}

// Called under the execution lock for a permanent failure of this activation.
func (s *Server) recordActivationFailure(ctx context.Context, sb *store.SandboxRecord, err error, reason string) error {
	sb.State, sb.FailureReason = store.SandboxStateFailed, reason
	log.Printf("sandbox activation failed sandbox=%q execution=%d detail=%q", sb.SandboxID, sb.ExecutionID, err)
	if saveErr := s.cfg.Meta.SaveSandbox(ctx, sb); saveErr != nil {
		return errors.Join(err, saveErr)
	}
	return err
}

// Keep the lifecycle lock for placement and publication. Recheck the durable
// assignment after waiting for a Carrier or for the worker to activate it.
func (s *Server) advanceActivation(ctx context.Context, sb *store.SandboxRecord, lock *activationLock) (*store.SandboxRecord, error) {
	return s.advanceWithSnapshot(ctx, sb, lock, nil)
}

func (s *Server) advanceWithSnapshot(ctx context.Context, sb *store.SandboxRecord, lock *activationLock, snapshot *store.SnapshotRecord) (*store.SandboxRecord, error) {
	if sb.State != store.SandboxStateCreating && sb.State != store.SandboxStateResuming {
		return nil, store.ErrTransitionLocked
	}
	if sb.PendingPlacement == nil {
		lock.close()
	}
	var claimed *activationWorker
	mounts, err := s.runtimeVolumeMounts(ctx, sb)
	if err != nil {
		return nil, err
	}
	var volumeStoreID string
	if len(mounts) != 0 {
		volumeStoreID = s.cfg.VolumeStoreID
	}
	if sb.ActiveSnapshotID != "" && snapshot == nil {
		snapshot, err = s.cfg.Meta.GetSnapshot(ctx, sb.ActiveSnapshotID)
		if err != nil {
			return nil, err
		}
	}
	if sb.PendingPlacement == nil {
		request := PlacementRequest{VolumeStoreID: volumeStoreID, RequireEgressPolicy: s.cfg.RequireEgressPolicy || sb.EgressPolicy != nil, LifecycleID: sb.LifecycleID, Tier: sb.Tier, SnapshotID: sb.ActiveSnapshotID, OriginNodeID: sb.OriginNodeID, AllowFilesystemOnlyFallback: sb.AllowFilesystemOnlyFallback}
		if snapshot != nil {
			request.RequiredFingerprint = snapshot.Fingerprint
			request.emptyPageImage = snapshot.TotalMemoryBytes == 0
			request.checkLocalRestore = s.checkLocalRestore
			if s.cfg.CAS != nil {
				request.getManifest = func(ctx context.Context, id string) (*protocol.SnapshotManifest, error) {
					mf, err := s.cfg.CAS.GetManifest(ctx, id)
					if err != nil {
						return nil, err
					}
					return mf, snapshot.ValidateManifest(mf)
				}
			}
		}
		request.pull = s.requestWorker
		request.release = lock.close
		request.beforeClaim = func(waitCtx context.Context) error {
			if lock.release != nil {
				return nil
			}
			if err := s.relockActivation(waitCtx, sb.SandboxID, lock); err != nil {
				return err
			}
			current, err := s.cfg.Meta.GetSandbox(waitCtx, sb.SandboxID)
			if errors.Is(err, store.ErrNotFound) {
				return store.ErrStaleExecutionFence
			}
			if err != nil {
				return err
			}
			if current.ExecutionID != sb.ExecutionID || current.LifecycleID != sb.LifecycleID {
				return store.ErrStaleExecutionFence
			}
			if current.State != sb.State && current.State != store.SandboxStateRunning {
				return store.ErrTransitionLocked
			}
			sb = current
			if sb.PendingPlacement != nil || sb.State == store.SandboxStateRunning {
				return errActivationAdvanced
			}
			return nil
		}
		wait := func(waitCtx context.Context, ready func(context.Context) error) error {
			lock.close()
			if err := ready(waitCtx); err != nil {
				return err
			}
			return request.beforeClaim(waitCtx)
		}
		dec, err := s.cfg.Placement.selectAndClaimSlot(ctx, request, wait)
		if dec != nil && dec.worker != nil {
			claimed = dec.worker
			defer claimed.cancel()
		}
		if err == nil || errors.Is(err, errMemoryCheckpointUnavailable) {
			if checkErr := request.beforeClaim(ctx); checkErr != nil {
				err = checkErr
			}
		}
		if errors.Is(err, errActivationAdvanced) {
			if claimed != nil {
				claimed.cancel()
				claimed = nil
			}
			if sb.State == store.SandboxStateRunning {
				return s.replaySandbox(ctx, sb)
			}
		} else if errors.Is(err, errMemoryCheckpointUnavailable) {
			return nil, s.recordActivationFailure(ctx, sb, err, err.Error())
		} else if err != nil {
			return nil, err
		} else {
			slot := dec.Slot
			slot.NodeID, slot.NodeIP, slot.NodeGRPCAddr = dec.Node.NodeID, dec.Node.NodeIP, dec.Node.GRPCAddr
			// Record the intent to hydrate with the assignment. If we crash before
			// the RPC, deletion fences an unstarted slot using this same identity.
			sb.PendingPlacement = &store.ActivationPlacement{Slot: slot, RestoreMode: dec.RestoreMode, RequireEgressPolicy: request.RequireEgressPolicy, HydrationStarted: true}
			sb.CurrentNodeID, sb.CurrentSlotID = slot.NodeID, slot.SlotID
			// Persist the reservation's writer before activation can admit traffic.
			// A repaired route on a later writer can have lost active requests.
			sb.PlacementWriter = dec.Writer
			sb.CarrierPodNamespace, sb.CarrierPodName = slot.PodNamespace, slot.PodName
			sb.PodIP = slot.PodIP
			sb.PoolAllocation = "WARM_POOL"
			if dec.ColdFallback {
				sb.PoolAllocation = "COLD_FALLBACK"
			}
			if err = s.cfg.Meta.SaveSandbox(ctx, sb); err != nil {
				return nil, err
			}
		}
	}
	if err := s.cfg.Catalog.FinishReservation(ctx, sb.LifecycleID, false); err != nil {
		return nil, err
	}
	p := sb.PendingPlacement
	if !p.HydrationStarted || (s.cfg.RequireEgressPolicy && !p.RequireEgressPolicy) {
		p.RequireEgressPolicy = p.RequireEgressPolicy || s.cfg.RequireEgressPolicy
		p.HydrationStarted = true
		if err := s.cfg.Meta.SaveSandbox(ctx, sb); err != nil {
			return nil, err
		}
	}
	req := &protocol.ActivateSlotRequest{VolumeStoreID: volumeStoreID, EgressPolicy: sb.EgressPolicy, Slot: p.Slot, SandboxID: sb.SandboxID, ExecutionID: sb.ExecutionID, LifecycleID: sb.LifecycleID,
		TemplateID: sb.TemplateID, SnapshotID: sb.ActiveSnapshotID, RestoreMode: p.RestoreMode,
		BaseImage: sb.BaseImage, BootstrapToken: sb.BootstrapToken, AccessToken: sb.AccessToken, EnvVars: sb.EnvVars, Volumes: mounts, CPUMillis: sb.CPUMillis, MemoryBytes: sb.MemoryBytes, DeferRoutePublication: true}
	if snapshot != nil {
		req.ManifestDigest = snapshot.ManifestDigest
	}
	// Release the session before the RPC. Retries use the same durable
	// assignment and the worker serializes activation and release on the slot.
	lock.close()
	bindActivationOwner(req, sb.TenantID, p.RequireEgressPolicy)
	var result *protocol.ActivateSlotResponse
	var hydrateErr error
	if claimed != nil {
		result, hydrateErr = claimed.pull.Activate(req)
		claimed.cancel()
	} else {
		node, err := s.nodeClient(ctx, p.Slot.NodeID, p.Slot.NodeGRPCAddr)
		if err != nil {
			return nil, err
		}
		result, hydrateErr = node.ActivateSlot(ctx, req)
	}
	if hydrateErr != nil && status.Code(hydrateErr) != codes.FailedPrecondition {
		return nil, hydrateErr // An ambiguous start can replay on the same slot.
	}
	if err := s.relockActivation(ctx, sb.SandboxID, lock); err != nil {
		return nil, err
	}
	current, err := s.cfg.Meta.GetSandbox(ctx, sb.SandboxID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, store.ErrStaleExecutionFence
	}
	if err != nil {
		return nil, err
	}
	if current.ExecutionID != sb.ExecutionID || current.LifecycleID != sb.LifecycleID ||
		current.CurrentNodeID != sb.CurrentNodeID || current.CurrentSlotID != sb.CurrentSlotID {
		return nil, store.ErrStaleExecutionFence
	}
	if current.State == store.SandboxStateRunning {
		return s.replaySandbox(ctx, current)
	}
	if current.State != sb.State || current.PendingPlacement == nil || *current.PendingPlacement != *p {
		return nil, store.ErrStaleExecutionFence
	}
	sb = current
	if hydrateErr != nil {
		return nil, s.recordActivationFailure(ctx, sb, hydrateErr, status.Convert(hydrateErr).Message())
	}
	if result.ExecutionID != sb.ExecutionID || result.SandboxID != sb.SandboxID || result.PodIP == "" {
		return nil, fmt.Errorf("unexpected activation result for slot %s", p.Slot.SlotID)
	}
	sb.PodIP = result.PodIP
	sb.RestoreMode = result.RestoreMode
	if sb.RestoreMode == "" {
		sb.RestoreMode = p.RestoreMode // Older workers may omit the result field.
	}
	sb.ArenaTier = result.ArenaTier
	sb.RestoreViewCopiedBytes = result.RestoreViewCopiedBytes
	sb.OriginNodeID = sb.CurrentNodeID
	var event store.WebhookBuilder
	switch {
	case sb.State == store.SandboxStateResuming:
		event = recordEvent("sandbox.resumed", sb, publicSandbox)
	case sb.ForkOperationID == "":
		event = recordEvent("sandbox.created", sb, publicSandbox)
	}
	sb.State = store.SandboxStateRunning
	sb.PendingPlacement = nil
	if err := s.cfg.Meta.SaveSandboxWithEvent(ctx, sb, event); err != nil {
		return nil, err
	}
	if event != nil {
		s.wakeWebhookWorker()
	}
	route := protocol.RouteRecord{NodeID: sb.CurrentNodeID, NodeIP: p.Slot.NodeIP, NodeGRPCAddr: p.Slot.NodeGRPCAddr, SlotID: sb.CurrentSlotID,
		SandboxID: sb.SandboxID, ExecutionID: sb.ExecutionID, LifecycleID: sb.LifecycleID, CarrierPodName: sb.CarrierPodName, PodNamespace: sb.CarrierPodNamespace, PodIP: sb.PodIP, StartedAt: time.Now().UTC()}
	route.AccessDigest = protocol.AccessDigest(sb.AccessToken)
	route.OwnerKey = store.OwnerKey(route)
	if err := s.cfg.Catalog.PublishRoute(ctx, route); err != nil {
		return nil, err
	}
	_ = s.cfg.Catalog.TouchSandboxActive(ctx, sb.SandboxID, time.Now().UTC())
	return sb, nil
}

// The sweep's observation may predate a suspend or delete. Recheck under
// the lock rather than issuing a fresh user-requested resume.
func (s *Server) resumePending(ctx context.Context, observed *store.SandboxRecord) (*store.SandboxRecord, error) {
	lock, err := s.lockActivation(ctx, observed.SandboxID)
	if err != nil {
		return nil, err
	}
	defer lock.close()
	current, err := s.cfg.Meta.GetSandbox(ctx, observed.SandboxID)
	if err != nil {
		return nil, err
	}
	if current.State != observed.State || current.ExecutionID != observed.ExecutionID || current.LifecycleID != observed.LifecycleID {
		return nil, store.ErrStaleExecutionFence
	}
	return s.advanceActivation(ctx, current, lock)
}
