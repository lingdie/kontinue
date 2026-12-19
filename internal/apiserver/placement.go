package apiserver

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/singleflight"
)

type scoredNode struct {
	hb     protocol.NodeHeartbeat
	score  float64
	pinned bool
	origin bool
	mode   string
}

type PlacementRequest struct {
	release                     func()
	pull                        func(context.Context, protocol.ActivationOffer, []protocol.NodeHeartbeat) (*activationWorker, error)
	beforeClaim                 func(context.Context) error
	VolumeStoreID               string
	RequireEgressPolicy         bool
	LifecycleID                 string
	Tier                        string
	SnapshotID                  string
	OriginNodeID                string
	RequiredFingerprint         protocol.CompatibilityFingerprint
	AllowFilesystemOnlyFallback bool
	emptyPageImage              bool
	checkLocalRestore           func(context.Context, protocol.NodeHeartbeat, string) (bool, error)
	getManifest                 func(context.Context, string) (*protocol.SnapshotManifest, error)
}

type PlacementDecision struct {
	worker      *activationWorker
	Writer      string
	Node        protocol.NodeHeartbeat
	Slot        protocol.CarrierSlot
	RestoreMode string
	Allocation  string
}

// ColdSlotAllocator checks Kubernetes eligibility and provisions direct-bound Carriers when warm capacity is exhausted.
type ColdSlotAllocator interface {
	NodeAvailable(context.Context, string) (bool, error)
	PendingColdNode(ctx context.Context, tier, lifecycleID string) (string, error)
	AllocateColdCarrierSlot(ctx context.Context, node protocol.NodeHeartbeat, tier, lifecycleID string, pending bool, wait placementWait) (*store.SlotReservation, error)
}

// The waiter releases the lifecycle lock for read-only work, then rechecks the execution before placement can mutate the catalog.
type placementWait func(context.Context, func(context.Context) error) error

func (wait placementWait) read(ctx context.Context, read func(context.Context) error) error {
	if wait == nil {
		return read(ctx)
	}
	return wait(ctx, read)
}

type PlacementEngine struct {
	catalog       store.RuntimeCatalog
	coldAllocator ColdSlotAllocator
	nodeReads     singleflight.Group
	coldMu        sync.Mutex
	coldInFlight  map[string]int
}

func NewPlacementEngine(catalog store.RuntimeCatalog, coldAllocator ColdSlotAllocator) *PlacementEngine {
	return &PlacementEngine{
		catalog:       catalog,
		coldAllocator: coldAllocator,
		coldInFlight:  make(map[string]int),
	}
}

// SelectAndClaimSlot implements Best-of-K memory-aware placement:
//  1. Filters nodes by CPU/runsc CompatibilityFingerprint;
//  2. Ranks OriginNode (L2 NVMe hit) > L1 tmpfs pinned nodes > Free memory headroom;
//  3. Atomically claims an idle Carrier Slot via Redis Lua SPOP;
//  4. Falls back to cold Carrier allocation when the warm pool is empty.
//     Filesystem fallback requires an opted-in caller, a capable node and a declared rootfs layer.
func (p *PlacementEngine) SelectAndClaimSlot(ctx context.Context, req PlacementRequest) (*PlacementDecision, error) {
	return p.selectAndClaimSlot(ctx, req, nil)
}

func (p *PlacementEngine) selectAndClaimSlot(ctx context.Context, req PlacementRequest, wait placementWait) (_ *PlacementDecision, retErr error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "placement.select_and_claim_slot",
		attribute.String(telemetry.AttrSnapshotID, req.SnapshotID),
		attribute.String("origin.node_id", req.OriginNodeID),
	)
	defer func() { telemetry.EndSpan(span, retErr) }()

	if req.Tier == "" {
		req.Tier = protocol.DefaultCarrierTier
	}
	nodes, err := p.catalog.ListHealthyNodes(ctx)
	if err != nil {
		retErr = err
		return nil, err
	}
	if len(nodes) == 0 {
		retErr = fmt.Errorf("%w: no healthy kontinued worker nodes registered", store.ErrNoIdleCarrierSlot)
		return nil, retErr
	}

	// A zero-byte page image can be an empty memory checkpoint or a pure
	// filesystem capture. Resolve the manifest once for the whole placement.
	restoreManifest := sync.OnceValues(func() (*protocol.SnapshotManifest, error) {
		if req.getManifest == nil {
			return nil, errors.New("restore requires access to the snapshot manifest")
		}
		req.unlock()
		mf, err := req.getManifest(ctx, req.SnapshotID)
		if err == nil && (mf == nil || mf.SnapshotID != req.SnapshotID) {
			return nil, errors.New("restore manifest snapshot ID mismatch")
		}
		return mf, err
	})
	byNode := make(map[string]scoredNode, len(nodes))
	var candidates, localOnly, fallback []scoredNode
	for _, n := range nodes {
		if req.VolumeStoreID != "" && req.VolumeStoreID != n.VolumeStoreID {
			continue
		}
		if req.RequireEgressPolicy && !n.CarrierEgress {
			continue
		}
		mode := protocol.RestoreModeCold
		if req.SnapshotID != "" {
			mode = protocol.RestoreModeMemory
			compatible := req.RequiredFingerprint.CompatibleWith(n.Fingerprint)
			if req.emptyPageImage {
				mf, err := restoreManifest()
				if err != nil {
					return nil, err
				}
				if mf.PagesImgTotalSize != 0 {
					return nil, errors.New("restore manifest disagrees with the recorded page image size")
				}
				if !mf.IncludeMemory && !req.AllowFilesystemOnlyFallback {
					return nil, errMemoryCheckpointUnavailable
				}
				compatible = compatible && mf.IncludeMemory && mf.Fingerprint.CompatibleWith(n.Fingerprint)
			}
			if !compatible {
				if !req.AllowFilesystemOnlyFallback || !n.FilesystemRestore || !req.RequiredFingerprint.SameArchitecture(n.Fingerprint) {
					continue
				}
				mode = protocol.RestoreModeFilesystemOnly
			}
		}
		// Add small jitter (0..1.0) so equal-score nodes balance burst traffic evenly instead ofherd-piling node 0.
		score := memoryHeadroomScore(n) + rand.Float64()
		if req.OriginNodeID != "" && n.NodeID == req.OriginNodeID {
			score += 1000.0
		}
		if req.SnapshotID != "" && slices.Contains(n.L1Snapshots, req.SnapshotID) {
			score += 500.0
		}
		candidate := scoredNode{
			hb:     n,
			score:  score,
			mode:   mode,
			pinned: req.SnapshotID != "" && slices.Contains(n.L1Snapshots, req.SnapshotID),
			origin: n.NodeID == req.OriginNodeID,
		}
		byNode[n.NodeID] = candidate
		// Retain the worker for reservation and pending-Pod replay only.
		if n.ArenaPressure {
			continue
		}
		switch {
		case mode == protocol.RestoreModeFilesystemOnly:
			fallback = append(fallback, candidate)
		case mode == protocol.RestoreModeMemory && !n.RemoteMemoryRestore:
			localOnly = append(localOnly, candidate)
		default:
			candidates = append(candidates, candidate)
		}
	}

	checkLayer := func() error {
		mf, err := restoreManifest()
		if err != nil {
			return err
		}
		if !mf.HasFilesystemLayer() || !req.RequiredFingerprint.SameArchitecture(mf.Fingerprint) {
			return errNoFilesystemLayer
		}
		return nil
	}
	// A reservation can predate a newly healthy memory-compatible worker.
	// Keep its original node on replay while preferring full restore for new work.
	decision := func(reservation *store.SlotReservation) (*PlacementDecision, error) {
		cand, ok := byNode[reservation.Slot.NodeID]
		if !ok {
			return nil, fmt.Errorf("%w: reserved slot %s is on an unavailable or incompatible worker", store.ErrNoIdleCarrierSlot, reservation.Slot.SlotID)
		}
		if cand.mode == protocol.RestoreModeFilesystemOnly {
			if err := checkLayer(); err != nil {
				return nil, err
			}
		}
		span.SetAttributes(attribute.String(telemetry.AttrNodeID, cand.hb.NodeID), attribute.String(telemetry.AttrSlotID, reservation.Slot.SlotID), attribute.String(telemetry.AttrRestoreMode, cand.mode), attribute.String("carrier.allocation", reservation.Allocation))
		return &PlacementDecision{
			Node:        cand.hb,
			Slot:        reservation.Slot,
			Writer:      reservation.Writer,
			RestoreMode: cand.mode,
			Allocation:  reservation.Allocation,
		}, nil
	}
	// Cordon applies to new work. A lifecycle with an assignment or an already
	// submitted cold Pod must finish on its original node, including on replay.
	if req.LifecycleID != "" {
		previous, err := p.catalog.LookupReservation(ctx, req.LifecycleID)
		if err != nil {
			return nil, err
		}
		if previous != nil {
			return decision(previous)
		}
	}
	if req.LifecycleID != "" && p.coldAllocator != nil {
		pending, err := p.coldAllocator.PendingColdNode(ctx, req.Tier, req.LifecycleID)
		if err != nil {
			return nil, err
		}
		if pending != "" {
			cand, ok := byNode[pending]
			if !ok {
				return nil, fmt.Errorf("%w: pending Carrier node %s is unavailable or incompatible", store.ErrNoIdleCarrierSlot, pending)
			}
			if cand.mode == protocol.RestoreModeFilesystemOnly {
				if err := checkLayer(); err != nil {
					return nil, err
				}
			}
			if err := req.fence(ctx); err != nil {
				return nil, err
			}
			r, err := p.coldAllocator.AllocateColdCarrierSlot(ctx, cand.hb, req.Tier, req.LifecycleID, true, wait)
			if err != nil {
				return nil, err
			}
			return decision(r)
		}
	}

	var eligible []scoredNode
	for _, group := range [][]scoredNode{candidates, localOnly, fallback} {
		if len(group) == 0 {
			continue
		}
		// Without a cold allocator, a reachable pager with an empty pool
		// cannot supply a Carrier. Try a locally restorable warm slot before
		// returning. Preserve full memory whenever a compatible node exists.
		if len(eligible) > 0 && (p.coldAllocator != nil || group[0].mode == protocol.RestoreModeFilesystemOnly) {
			break
		}
		slices.SortFunc(group, func(a, b scoredNode) int {
			if a.score > b.score {
				return -1
			}
			if a.score < b.score {
				return 1
			}
			return 0
		})
		var ready []scoredNode
		for _, cand := range group {
			req.unlock()
			if p.coldAllocator != nil {
				available, err := p.previewNode(ctx, cand.hb.NodeID)
				if err != nil {
					return nil, err
				}
				if !available {
					continue
				}
			}
			if cand.mode == protocol.RestoreModeMemory && !cand.hb.RemoteMemoryRestore {
				available, err := req.probeLocalPages(ctx, cand.hb, nil)
				if err != nil {
					return nil, err
				}
				if !available {
					continue
				}
			}
			if cand.mode == protocol.RestoreModeFilesystemOnly {
				if err := checkLayer(); err != nil {
					return nil, err
				}
			}
			eligible = append(eligible, cand)
			ready = append(ready, cand)
		}
		// Keep the existing locality order. Workers with the same hot snapshot
		// can take a pending job from one another before a Carrier is assigned.
		for len(ready) > 0 {
			end := 1
			first := ready[0]
			supported := req.pull != nil && first.hb.ActivationConcurrency > 0
			if supported {
				for end < len(ready) && ready[end].hb.ActivationConcurrency > 0 && first.sameLocality(ready[end]) {
					end++
				}
				nodes := make([]protocol.NodeHeartbeat, 0, end)
				for _, candidate := range ready[:end] {
					nodes = append(nodes, candidate.hb)
				}
				reserved, worker, err := p.pullIdleSlot(ctx, req, nodes, end == len(ready))
				if err != nil {
					return nil, err
				}
				if reserved != nil {
					d, err := decision(reserved)
					if err != nil {
						if worker != nil {
							worker.cancel()
						}
						return nil, err
					}
					d.worker = worker
					return d, nil
				}
			} else {
				if err := req.fence(ctx); err != nil {
					return nil, err
				}
				r, err := p.catalog.ReserveIdleSlot(ctx, first.hb.NodeID, req.Tier, req.LifecycleID)
				if err == nil {
					return decision(r)
				}
				if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
					return nil, err
				}
			}
			ready = ready[end:]
		}
	}
	if len(eligible) == 0 {
		return nil, fmt.Errorf("%w: no eligible compatible worker", store.ErrNoIdleCarrierSlot)
	}
	if p.coldAllocator != nil {
		// Discovery can publish the original reservation while checking workers.
		previous, err := p.catalog.LookupReservation(ctx, req.LifecycleID)
		if err != nil {
			return nil, err
		}
		if previous != nil {
			return decision(previous)
		}
		// Count both provisioning and queued requests so a burst does not
		// concentrate its Carrier starts on one compatible worker.
		if err := req.fence(ctx); err != nil {
			return nil, err
		}
		p.coldMu.Lock()
		pick := eligible[0]
		for _, cand := range eligible {
			if p.coldInFlight[cand.hb.NodeID] < p.coldInFlight[pick.hb.NodeID] {
				pick = cand
			}
		}
		nodeID := pick.hb.NodeID
		p.coldInFlight[nodeID]++
		p.coldMu.Unlock()
		r, err := p.coldAllocator.AllocateColdCarrierSlot(ctx, pick.hb, req.Tier, req.LifecycleID, false, wait)
		p.coldMu.Lock()
		p.coldInFlight[nodeID]--
		if p.coldInFlight[nodeID] == 0 {
			delete(p.coldInFlight, nodeID)
		}
		p.coldMu.Unlock()
		if err != nil {
			retErr = err
			return nil, err
		}
		return decision(r)
	}

	retErr = store.ErrNoIdleCarrierSlot
	return nil, retErr
}

// Share overlapping eligibility reads during ranking. Each selected pull
// worker gets a fresh check after its offer and before reserving the Carrier.
func (p *PlacementEngine) previewNode(ctx context.Context, id string) (bool, error) {
	result := p.nodeReads.DoChan(id, func() (any, error) {
		readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		return p.coldAllocator.NodeAvailable(readCtx, id)
	})
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case r := <-result:
		if r.Err != nil {
			return false, r.Err
		}
		return r.Val.(bool), nil
	}
}

// A failed node query excludes that candidate. Errors reacquiring the lifecycle
// lock belong to the placement itself and must stop all attempts to reserve.
func (req PlacementRequest) probeLocalPages(ctx context.Context, node protocol.NodeHeartbeat, wait placementWait) (bool, error) {
	if req.checkLocalRestore == nil {
		return false, nil
	}
	var available bool
	probe := func(ctx context.Context) error {
		ok, err := req.checkLocalRestore(ctx, node, req.SnapshotID)
		if err != nil {
			trace.SpanFromContext(ctx).RecordError(fmt.Errorf("probe local restore on %s: %w", node.NodeID, err))
		}
		available = err == nil && ok
		return ctx.Err()
	}
	err := wait.read(ctx, probe)
	return available, err
}

func memoryHeadroomScore(n protocol.NodeHeartbeat) float64 {
	if n.TotalMemBytes <= 0 || n.FreeMemBytes < 0 || n.FreeMemBytes > n.TotalMemBytes {
		return -1 // Keep unknown capacity behind measured nodes at the same snapshot locality.
	}
	return (float64(n.FreeMemBytes) / float64(n.TotalMemBytes)) * 100.0
}

func (req PlacementRequest) fence(ctx context.Context) error {
	if req.beforeClaim != nil {
		return req.beforeClaim(ctx)
	}
	return nil
}

func (n scoredNode) sameLocality(other scoredNode) bool {
	if n.pinned && other.pinned {
		return true
	}
	return n.pinned == other.pinned && n.origin == other.origin
}

func (req PlacementRequest) unlock() {
	if req.release != nil {
		req.release()
	}
}
