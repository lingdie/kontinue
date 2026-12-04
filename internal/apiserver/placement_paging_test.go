package apiserver

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"google.golang.org/grpc"
)

func pagingFingerprint() protocol.CompatibilityFingerprint {
	return protocol.CompatibilityFingerprint{Architecture: "amd64", CPUProfileHash: "cpu", RunscVersion: "runsc version fixture"}
}

func TestMemoryPlacementDuringPagerOutage(t *testing.T) {
	for _, tc := range []struct {
		name           string
		healthy, local bool
		probeErr       error
		wantNode       string
		wantProbes     int
	}{
		{"reachable pager before offline origin", true, true, nil, "target", 0},
		{"complete local snapshot", false, true, nil, "origin", 1},
		{"manifest without pages", false, false, nil, "", 1},
		{"unreachable worker", false, false, errors.New("offline"), "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cat := store.NewMemoryRuntimeCatalog()
			nodes := []protocol.NodeHeartbeat{{NodeID: "origin", Fingerprint: pagingFingerprint(), L2Snapshots: []string{"snap"}}}
			if tc.healthy {
				nodes = append(nodes, protocol.NodeHeartbeat{NodeID: "target", Fingerprint: pagingFingerprint(), RemoteMemoryRestore: true})
			}
			for _, node := range nodes {
				if err := cat.UpsertNodeHeartbeat(ctx, node, time.Minute); err != nil {
					t.Fatal(err)
				}
				if err := cat.RegisterIdleSlot(ctx, protocol.CarrierSlot{NodeID: node.NodeID, SlotID: "slot-" + node.NodeID}); err != nil {
					t.Fatal(err)
				}
			}
			probes := 0
			req := PlacementRequest{RequiredFingerprint: pagingFingerprint(), SnapshotID: "snap", OriginNodeID: "origin", LifecycleID: "restore",
				checkLocalRestore: func(_ context.Context, n protocol.NodeHeartbeat, snapshot string) (bool, error) {
					probes++
					if n.NodeID != "origin" || snapshot != "snap" {
						t.Fatalf("unexpected probe of %s on %s", snapshot, n.NodeID)
					}
					return tc.local, tc.probeErr
				}}
			got, err := NewPlacementEngine(cat, nil).SelectAndClaimSlot(ctx, req)
			if probes != tc.wantProbes {
				t.Fatalf("got %d probes, want %d", probes, tc.wantProbes)
			}
			if tc.wantNode == "" {
				if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
					t.Fatalf("got %+v, %v", got, err)
				}
				res, err := cat.LookupReservation(ctx, req.LifecycleID)
				if err != nil || res != nil {
					t.Fatalf("unusable restore claimed a slot: %+v, %v", res, err)
				}
				return
			}
			if err != nil || got.Node.NodeID != tc.wantNode || got.RestoreMode != protocol.RestoreModeMemory {
				t.Fatalf("got %+v, %v", got, err)
			}
		})
	}
}

type heldRestoreProbe struct {
	activationReplayNode
	entered chan struct{}
	resume  chan struct{}
}

func (n *heldRestoreProbe) CheckLocalRestore(ctx context.Context, _ *protocol.CheckLocalRestoreRequest) (*protocol.CheckLocalRestoreResponse, error) {
	close(n.entered)
	select {
	case <-n.resume:
		return &protocol.CheckLocalRestoreResponse{Available: true}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestDeleteDuringLocalRestoreProbe(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		node := &heldRestoreProbe{entered: make(chan struct{}), resume: make(chan struct{})}
		release := sync.OnceFunc(func() { close(node.resume) })
		worker := grpc.NewServer()
		protocol.RegisterNodeControlServer(worker, node)
		go func() { _ = worker.Serve(lis) }()
		defer worker.Stop()
		cat := store.NewMemoryRuntimeCatalog()
		server := NewServer(ServerConfig{Meta: meta, Catalog: cat})
		defer server.Close()
		if err := cat.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: "worker", Fingerprint: pagingFingerprint(), GRPCAddr: lis.Addr().String()}, time.Minute); err != nil {
			t.Fatal(err)
		}
		slot := protocol.CarrierSlot{SlotID: "slot", NodeID: "worker"}
		if err := cat.RegisterIdleSlot(ctx, slot); err != nil {
			t.Fatal(err)
		}
		id := "local-check-" + randHex(6)
		if err := meta.CreateSnapshot(ctx, &store.SnapshotRecord{SnapshotID: id, TenantID: localTenant, Kind: protocol.SnapshotKindPersistent, TotalMemoryBytes: 4096, Fingerprint: pagingFingerprint()}); err != nil {
			t.Fatal(err)
		}
		defer meta.DeleteSnapshot(context.Background(), id)
		old := &store.SandboxRecord{SandboxID: id, TenantID: localTenant, ExecutionID: 3, LifecycleID: "previous", State: store.SandboxStateSuspended, ActiveSnapshotID: id}
		if err := meta.CreateSandbox(ctx, old); err != nil {
			t.Fatal(err)
		}
		defer meta.DeleteSandbox(context.Background(), id)
		finished := make(chan struct{})
		var resumeErr error
		go func() { defer close(finished); _, resumeErr = server.ResumeSandbox(ctx, id) }()
		defer func() { release(); <-finished }()
		select {
		case <-node.entered:
		case <-finished:
			t.Fatalf("resume ended before verifying local pages: %v", resumeErr)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if err := server.DeleteSandbox(ctx, id); err != nil {
			t.Fatalf("delete while local probe is pending: %v", err)
		}
		newer := &store.SandboxRecord{SandboxID: id, TenantID: localTenant, ExecutionID: 1, LifecycleID: "replacement", State: store.SandboxStateCreating}
		if err := meta.CreateSandbox(ctx, newer); err != nil {
			t.Fatal(err)
		}
		release()
		<-finished
		if !errors.Is(resumeErr, store.ErrStaleExecutionFence) {
			t.Fatalf("stale probe result: %v", resumeErr)
		}
		got, err := meta.GetSandbox(ctx, id)
		if err != nil || got.LifecycleID != newer.LifecycleID || got.PendingPlacement != nil {
			t.Fatalf("replacement changed: %v", err)
		}
		n, err := cat.CountIdleSlots(ctx, "worker", protocol.DefaultCarrierTier)
		if err != nil || n != 1 {
			t.Fatalf("stale restore consumed capacity: idle=%d err=%v", n, err)
		}
	})
}

func TestLocalRestoreOnWarmOnlyPool(t *testing.T) {
	ctx := t.Context()
	cat := store.NewMemoryRuntimeCatalog()
	for _, hb := range []protocol.NodeHeartbeat{{NodeID: "warm", Fingerprint: pagingFingerprint()}, {NodeID: "no-slot", Fingerprint: pagingFingerprint(), RemoteMemoryRestore: true}} {
		if err := cat.UpsertNodeHeartbeat(ctx, hb, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	if err := cat.RegisterIdleSlot(ctx, protocol.CarrierSlot{NodeID: "warm", SlotID: "assigned"}); err != nil {
		t.Fatal(err)
	}
	probes := 0
	req := PlacementRequest{RequiredFingerprint: pagingFingerprint(), SnapshotID: "snap", LifecycleID: "life", checkLocalRestore: func(context.Context, protocol.NodeHeartbeat, string) (bool, error) {
		probes++
		return true, nil
	}}
	p := NewPlacementEngine(cat, nil)
	first, err := p.SelectAndClaimSlot(ctx, req)
	if err != nil || first.Slot.SlotID != "assigned" {
		t.Fatalf("available local Carrier: got %+v, %v", first, err)
	}
	if err := cat.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: "no-slot"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	req.checkLocalRestore = func(context.Context, protocol.NodeHeartbeat, string) (bool, error) {
		probes++
		return false, nil
	}
	again, err := p.SelectAndClaimSlot(ctx, req)
	if err != nil || again.Slot.SlotID != first.Slot.SlotID || probes != 1 {
		t.Fatalf("warm reservation replay: got %+v, %v, probes=%d", again, err, probes)
	}
}
