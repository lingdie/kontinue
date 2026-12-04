package apiserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"google.golang.org/grpc"
)

type waitingActivationWorker struct {
	protocol.NodeControlServer
	offers  chan string
	ready   chan struct{}
	catalog store.RuntimeCatalog
}

func (w *waitingActivationWorker) PullActivation(offer *protocol.ActivationOffer, stream grpc.ServerStream) error {
	ctx := stream.Context()
	select {
	case w.offers <- offer.LifecycleID:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-w.ready:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := stream.SendMsg(offer); err != nil {
		return err
	}
	var req protocol.ActivateSlotRequest
	if err := stream.RecvMsg(&req); err != nil {
		return err
	}
	if req.LifecycleID != offer.LifecycleID {
		return fmt.Errorf("worker received another execution")
	}
	route := protocol.RouteRecord{NodeID: req.Slot.NodeID, SlotID: req.Slot.SlotID, SandboxID: req.SandboxID, LifecycleID: req.LifecycleID, ExecutionID: req.ExecutionID}
	if err := w.catalog.ReportExecution(ctx, route, store.ExecutionReport{State: store.OwnerReady}); err != nil {
		return err
	}
	return stream.SendMsg(&protocol.ActivateSlotResponse{SandboxID: req.SandboxID, ExecutionID: req.ExecutionID, PodIP: req.Slot.PodIP})
}

func TestUnassignedCreatesWaitForWorkerWithoutLockOrCarrier(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		catalog := store.NewMemoryRuntimeCatalog()
		api := NewServer(ServerConfig{Meta: meta, Catalog: catalog})
		defer api.Close()
		const count = 16
		prefix := "pull-" + randHex(6)
		fp := protocol.CompatibilityFingerprint{Architecture: "amd64", CPUProfileHash: "profile", RunscVersion: "test"}
		snap := &store.SnapshotRecord{SnapshotID: prefix, TemplateID: prefix, TenantID: localTenant, Kind: protocol.SnapshotKindGoldenTemplate, TotalMemoryBytes: 4096, Fingerprint: fp}
		if err := meta.CreateSnapshot(ctx, snap); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteSnapshot(context.Background(), prefix) })
		if err := meta.CreateTemplate(ctx, &store.TemplateRecord{TemplateID: prefix, TenantID: localTenant, Phase: "Ready", GoldenSnapshotID: prefix}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteTemplate(context.Background(), prefix) })
		startWorker := func(id string) *waitingActivationWorker {
			t.Helper()
			w := &waitingActivationWorker{offers: make(chan string, count), ready: make(chan struct{}), catalog: catalog}
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			srv := grpc.NewServer()
			protocol.RegisterNodeControlServer(srv, w)
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)
			err = catalog.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: id, GRPCAddr: lis.Addr().String(), ActivationConcurrency: count, Fingerprint: fp, RemoteMemoryRestore: true, L1Snapshots: []string{prefix}}, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			for i := range count {
				slot := protocol.CarrierSlot{NodeID: id, SlotID: fmt.Sprintf("%s-%d", id, i), PodIP: "10.0.0.8", Tier: protocol.DefaultCarrierTier}
				if err := catalog.RegisterIdleSlot(ctx, slot); err != nil {
					t.Fatal(err)
				}
			}
			return w
		}
		busy := startWorker("busy")
		free := startWorker("free")
		type outcome struct {
			sb  *store.SandboxRecord
			err error
		}
		done := make(chan outcome, count)
		for i := range count {
			id := fmt.Sprintf("%s-%d", prefix, i)
			t.Cleanup(func() { _ = meta.DeleteSandbox(context.Background(), id) })
			go func() {
				sb, err := api.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: id, TemplateID: prefix})
				done <- outcome{sb, err}
			}()
		}
		for _, w := range []*waitingActivationWorker{busy, free} {
			lives := map[string]bool{}
			for len(lives) < count {
				select {
				case life := <-w.offers:
					lives[life] = true
				case result := <-done:
					t.Fatalf("create finished before any worker was ready: %v", result.err)
				case <-ctx.Done():
					t.Fatalf("only %d offers reached a worker: %v", len(lives), ctx.Err())
				}
			}
		}
		for i := range count {
			id := fmt.Sprintf("%s-%d", prefix, i)
			sb, err := meta.GetSandbox(ctx, id)
			if err != nil || sb.PendingPlacement != nil || sb.ActiveSnapshotID != prefix || sb.State != store.SandboxStateCreating {
				t.Fatalf("expected durable, unassigned intent: %+v, %v", sb, err)
			}
			unlock, ok, err := meta.TryLeader(ctx, "sandbox/"+id)
			if err != nil || !ok {
				t.Fatalf("queued request held the lifecycle lock: %v", err)
			}
			unlock()
		}
		endGC, err := meta.LockSnapshotSet(ctx, true)
		if err != nil {
			t.Fatalf("worker wait prevented snapshot collection: %v", err)
		}
		endGC()
		close(free.ready)
		for range count {
			select {
			case result := <-done:
				if result.err != nil || result.sb.State != store.SandboxStateRunning || result.sb.CurrentNodeID != "free" {
					t.Fatalf("idle worker failed to take the job: %+v", result)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		if n, err := catalog.CountIdleSlots(ctx, "busy", protocol.DefaultCarrierTier); err != nil || n != count {
			t.Fatalf("busy node lost a Carrier: count=%d err=%v", n, err)
		}
	})
}

func TestReplayCreateAfterTemplateRemoved(t *testing.T) {
	ctx := t.Context()
	meta := store.NewMemoryMetadataStore()
	api := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
	defer api.Close()
	req := CreateSandboxRequest{SandboxID: "existing", RequestKey: "retry", TemplateID: "removed"}
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	record := &store.SandboxRecord{SandboxID: req.SandboxID, LifecycleID: "original", State: store.SandboxStateSuspended,
		CreateKey: createKeyDigest(ctx, req.RequestKey), CreateRequestHash: protocol.AccessDigest(string(body))}
	if err := meta.CreateSandbox(ctx, record); err != nil {
		t.Fatal(err)
	}
	got, err := api.CreateSandbox(ctx, req)
	if err != nil || got.LifecycleID != "original" {
		t.Fatalf("replay after template deletion: %#v, %v", got, err)
	}
	req.RequestKey = "other"
	if _, err := api.CreateSandbox(ctx, req); !errors.Is(err, store.ErrSandboxExists) {
		t.Fatalf("conflicting create: %v", err)
	}
	req.SandboxID = "fresh"
	if _, err := api.CreateSandbox(ctx, req); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing template for fresh ID: %v", err)
	}
}
