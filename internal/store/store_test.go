package store_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/redis/go-redis/v9"
)

func TestExecutionIDFencingAndSnapshotGC(t *testing.T) {
	ctx := context.Background()
	cat := store.NewMemoryRuntimeCatalog()
	meta := store.NewMemoryMetadataStore()

	// 1. Register & atomically claim Carrier Slot
	if err := cat.RegisterIdleSlot(ctx, protocol.CarrierSlot{
		SlotID: "slot-1",
		NodeID: "node-1",
		Tier:   protocol.DefaultCarrierTier,
		PodIP:  "10.244.1.10",
	}); err != nil {
		t.Fatalf("RegisterIdleSlot: %v", err)
	}
	slot, err := cat.ClaimIdleSlot(ctx, "node-1", protocol.DefaultCarrierTier)
	if err != nil || slot.SlotID != "slot-1" {
		t.Fatalf("ClaimIdleSlot got (%+v, %v)", slot, err)
	}
	if _, err := cat.ClaimIdleSlot(ctx, "node-1", protocol.DefaultCarrierTier); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
		t.Fatalf("expected ErrNoIdleCarrierSlot on empty pool, got %v", err)
	}

	// 2. ExecutionID Fencing: execution=2 publishes route; stale execution=1 cannot overwrite or delete it!
	current := protocol.RouteRecord{SandboxID: "sbx-1", ExecutionID: 2, PodIP: "10.244.1.11"}
	if err := cat.ReportExecution(ctx, current, store.ExecutionReport{State: store.OwnerReady}); err != nil {
		t.Fatal(err)
	}
	if err := cat.PublishRoute(ctx, current); err != nil {
		t.Fatalf("PublishRoute v2: %v", err)
	}
	stale := protocol.RouteRecord{SandboxID: "sbx-1", ExecutionID: 1, PodIP: "10.244.1.9"}
	if err := cat.ReportExecution(ctx, stale, store.ExecutionReport{State: store.OwnerReady}); err != nil {
		t.Fatal(err)
	}
	if err := cat.PublishRoute(ctx, stale); !errors.Is(err, store.ErrStaleExecutionFence) {
		t.Fatalf("expected stale PublishRoute v1 to fail with ErrStaleExecutionFence, got %v", err)
	}
	if err := cat.DeleteRouteFenced(ctx, "sbx-1", 1, ""); !errors.Is(err, store.ErrStaleExecutionFence) {
		t.Fatalf("expected stale DeleteRouteFenced v1 to fail, got %v", err)
	}
	r, err := cat.GetRoute(ctx, "sbx-1")
	if err != nil || r.PodIP != "10.244.1.11" {
		t.Fatalf("expected v2 route intact, got (%+v, %v)", r, err)
	}
	lifecycle := protocol.RouteRecord{SandboxID: "sbx-lifecycle", ExecutionID: 2, LifecycleID: "current", SlotID: "slot", PodIP: "10.244.1.12"}
	if err := cat.ReportExecution(ctx, lifecycle, store.ExecutionReport{State: store.OwnerReady}); err != nil {
		t.Fatal(err)
	}
	if err := cat.PublishRoute(ctx, lifecycle); err != nil {
		t.Fatalf("PublishRoute current lifecycle: %v", err)
	}
	if err := cat.DrainRoute(ctx, protocol.RouteRecord{SandboxID: "sbx-lifecycle", ExecutionID: 2, LifecycleID: "old", SlotID: "slot"}, ""); !errors.Is(err, store.ErrStaleExecutionFence) {
		t.Fatalf("expected stale lifecycle drain to fail, got %v", err)
	}
	if _, err := cat.GetRoute(ctx, "sbx-lifecycle"); err != nil {
		t.Fatalf("stale lifecycle drain removed current route: %v", err)
	}

	// 3. Reference-Counted Snapshot GC: superseded snapshot referenced by child diff is kept; unreferenced is collected!
	_ = meta.CreateSnapshot(ctx, &store.SnapshotRecord{SnapshotID: "snap-v1", Superseded: true, CreatedAt: time.Now()})
	_ = meta.CreateSnapshot(ctx, &store.SnapshotRecord{SnapshotID: "snap-v2", ParentSnapshotID: "snap-v1", Superseded: false, CreatedAt: time.Now()})
	_ = meta.CreateSnapshot(ctx, &store.SnapshotRecord{SnapshotID: "snap-orphan", Superseded: true, CreatedAt: time.Now()})
	_ = meta.CreateSnapshot(ctx, &store.SnapshotRecord{SnapshotID: "snap-template", Superseded: true, CreatedAt: time.Now()})
	if err := meta.CreateTemplate(ctx, &store.TemplateRecord{TemplateID: "tpl-live", Phase: "Ready", GoldenSnapshotID: "snap-template"}); err != nil {
		t.Fatal(err)
	}

	gcList, err := meta.ListGCandidateSnapshots(ctx)
	if err != nil || len(gcList) != 1 || gcList[0].SnapshotID != "snap-orphan" {
		t.Fatalf("expected only snap-orphan eligible for GC, got %+v (err=%v)", gcList, err)
	}
}

func TestSnapshotIDsAreImmutableInMemory(t *testing.T) {
	ctx := context.Background()
	meta := store.NewMemoryMetadataStore()
	first := &store.SnapshotRecord{SnapshotID: "immutable", Kind: protocol.SnapshotKindSessionSuspend, ManifestURI: "local://first"}
	if err := meta.CreateSnapshot(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := meta.CreateSnapshot(ctx, &store.SnapshotRecord{SnapshotID: first.SnapshotID, Kind: protocol.SnapshotKindLiveFork, ManifestURI: "local://replacement"}); !errors.Is(err, store.ErrSnapshotExists) {
		t.Fatalf("duplicate snapshot ID error=%v, want ErrSnapshotExists", err)
	}
	got, err := meta.GetSnapshot(ctx, first.SnapshotID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Kind != first.Kind || got.ManifestURI != first.ManifestURI {
		t.Fatalf("duplicate snapshot replaced original: got=%+v", got)
	}
}

func TestMemorySaveSandboxRequiresExistingRecord(t *testing.T) {
	meta := store.NewMemoryMetadataStore()
	sbx := &store.SandboxRecord{SandboxID: "missing"}
	if err := meta.SaveSandbox(context.Background(), sbx); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("save of missing sandbox error=%v, want ErrNotFound", err)
	}
}

func TestLeaderLockAndInflight(t *testing.T) {
	ctx := context.Background()
	meta := store.NewMemoryMetadataStore()
	rel, ok, err := meta.TryLeader(ctx, protocol.LeaderEvictor)
	if err != nil || !ok {
		t.Fatalf("first leader: ok=%v err=%v", ok, err)
	}
	if _, ok2, err2 := meta.TryLeader(ctx, protocol.LeaderEvictor); err2 != nil || ok2 {
		t.Fatalf("second leader should lose: ok=%v err=%v", ok2, err2)
	}
	rel()
	if _, ok3, _ := meta.TryLeader(ctx, protocol.LeaderEvictor); !ok3 {
		t.Fatal("leader should be free after release")
	}

	cat := store.NewMemoryRuntimeCatalog()
	n, err := cat.AdjustInflight(ctx, "sbx", 1)
	if err != nil || n != 1 {
		t.Fatalf("inflight +1: %d %v", n, err)
	}
	got, _ := cat.Inflight(ctx, "sbx")
	if got != 1 {
		t.Fatalf("inflight read %d", got)
	}
	if n, _ = cat.AdjustInflight(ctx, "sbx", -1); n != 0 {
		t.Fatalf("inflight back to 0, got %d", n)
	}
}

func TestPostgresPublicationBarrierAcrossReplicas(t *testing.T) {
	dsn := os.Getenv("KONTINUE_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("set KONTINUE_TEST_POSTGRES to a disposable PostgreSQL database")
	}
	ctx := context.Background()
	connect := func() *store.PostgresMetadataStore {
		s, err := store.NewPostgresMetadataStore(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		return s
	}
	publisher, collector := connect(), connect()
	done, err := publisher.LockSnapshotSet(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	bounded, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	release, err := collector.LockSnapshotSet(bounded, true)
	cancel()
	done()
	if err == nil {
		release()
		t.Fatal("exclusive collector overlapped active publisher")
	}
	release, err = collector.LockSnapshotSet(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	release()
}

func TestFailedOwnershipCannotForwardOrResurrect(t *testing.T) {
	t.Run("memory", func(t *testing.T) { checkFailedOwnership(t, store.NewMemoryRuntimeCatalog()) })
	t.Run("redis", func(t *testing.T) {
		addr := os.Getenv("KONTINUE_TEST_REDIS")
		if addr == "" {
			t.Skip("KONTINUE_TEST_REDIS is unset")
		}
		cat := store.NewRedisRuntimeCatalog(addr, "", 0)
		defer cat.Close()
		checkFailedOwnership(t, cat)
	})
}

func TestRedisOwnershipFromPreviousWriter(t *testing.T) {
	addr := os.Getenv("KONTINUE_TEST_REDIS")
	if addr == "" {
		t.Skip("KONTINUE_TEST_REDIS is unset")
	}
	ctx := t.Context()
	catalog := store.NewRedisRuntimeCatalog(addr, "", 0)
	defer catalog.Close()
	raw := redis.NewClient(&redis.Options{Addr: addr})
	defer raw.Close()
	route := protocol.RouteRecord{SandboxID: "writer-" + rand.Text(), ExecutionID: 1, LifecycleID: "life", SlotID: "slot", NodeID: "worker"}
	key := store.OwnerKey(route)
	defer raw.Del(context.Background(), key, protocol.RouteKey(route.SandboxID), "kt:admissions:"+route.SandboxID)
	ready := store.ExecutionReport{State: store.OwnerReady}
	if err := catalog.ReportExecution(ctx, route, ready); err != nil {
		t.Fatal(err)
	}
	if err := catalog.PublishRoute(ctx, route); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.AdmitRoute(ctx, route.SandboxID, "ongoing"); err != nil {
		t.Fatal(err)
	}
	if err := raw.HSet(ctx, key, "writer", "previous-history").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.ExecutionReport(ctx, route); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("accepted a report from another writer: %v", err)
	}
	if err := catalog.PublishRoute(ctx, route); !errors.Is(err, store.ErrStaleExecutionFence) {
		t.Fatalf("published with a stale owner: %v", err)
	}
	if _, err := catalog.AdmitRoute(ctx, route.SandboxID, "new"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("admitted using a stale owner: %v", err)
	}
	if err := catalog.RenewAdmission(ctx, route.SandboxID, "ongoing"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("renewed using a stale owner: %v", err)
	}
	if err := catalog.ReportExecution(ctx, route, ready); err != nil {
		t.Fatal(err)
	}
	if got, err := catalog.AdmitRoute(ctx, route.SandboxID, "confirmed"); err != nil || got.OwnerKey != key {
		t.Fatalf("fresh worker confirmation did not restore the route: %v", err)
	}
}

func TestRedisCapacityFromPreviousWriter(t *testing.T) {
	addr := os.Getenv("KONTINUE_TEST_REDIS")
	if addr == "" {
		t.Skip("KONTINUE_TEST_REDIS is unset")
	}
	ctx := t.Context()
	catalog := store.NewRedisRuntimeCatalog(addr, "", 0)
	defer catalog.Close()
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	slot := protocol.CarrierSlot{NodeID: "worker-" + rand.Text(), SlotID: "slot-" + rand.Text(), Tier: "default"}
	pool := protocol.IdlePoolKey(slot.NodeID, slot.Tier)
	life := "life-" + rand.Text()
	key := "kt:placement:" + life
	defer client.Del(context.Background(), pool, "kt:pool-writer:"+pool, protocol.CarrierMetaKey(slot.SlotID), "kt:carrier:used:"+slot.SlotID, key)
	if err := catalog.RegisterIdleSlot(ctx, slot); err != nil {
		t.Fatal(err)
	}
	if err := client.Set(ctx, "kt:pool-writer:"+pool, "former", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if n, err := catalog.CountIdleSlots(ctx, slot.NodeID, slot.Tier); err != nil || n != 0 {
		t.Fatalf("counted capacity from old writer: %d %v", n, err)
	}
	if _, err := catalog.ReserveIdleSlot(ctx, slot.NodeID, slot.Tier, life, false); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
		t.Fatalf("claimed from old pool: %v", err)
	}
	if ok, err := catalog.RegisterColdCarrier(ctx, slot, life, "former"); err != nil || ok {
		t.Fatalf("accepted delayed discovery: %v %v", ok, err)
	}
	if err := catalog.RegisterIdleSlot(ctx, slot); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.ReserveIdleSlot(ctx, slot.NodeID, slot.Tier, life, false); err != nil {
		t.Fatal(err)
	}
	stale, err := json.Marshal(map[string]any{"slot": slot, "writer": "former", "cold": false})
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{"lookup", "claim", "return unused"} {
		if err := client.Set(ctx, key, stale, time.Minute).Err(); err != nil {
			t.Fatal(err)
		}
		switch op {
		case "lookup":
			if r, err := catalog.LookupReservation(ctx, life); err != nil || r != nil {
				t.Fatalf("replayed old reservation: %v %v", r, err)
			}
		case "claim":
			if _, err := catalog.ReserveIdleSlot(ctx, slot.NodeID, slot.Tier, life, false); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
				t.Fatalf("claimed old reservation: %v", err)
			}
		case "return unused":
			if err := catalog.FinishReservation(ctx, life, true); err != nil {
				t.Fatal(err)
			}
			if n, err := catalog.CountIdleSlots(ctx, slot.NodeID, slot.Tier); err != nil || n != 0 {
				t.Fatalf("returned stale reservation to new pool: %d %v", n, err)
			}
		}
	}
}

func checkFailedOwnership(t *testing.T, cat store.RuntimeCatalog) {
	ctx := context.Background()
	id := "recovery-" + rand.Text()
	old := protocol.RouteRecord{SandboxID: id, ExecutionID: 1, LifecycleID: "old", SlotID: "a", NodeID: "worker"}
	old.OwnerKey = store.OwnerKey(old)
	if err := cat.PublishRoute(ctx, old); !errors.Is(err, store.ErrStaleExecutionFence) {
		t.Fatal(err)
	}
	if err := cat.ReportExecution(ctx, old, store.ExecutionReport{State: store.OwnerReady}); err != nil {
		t.Fatal(err)
	}
	if err := cat.PublishRoute(ctx, old); err != nil {
		t.Fatal(err)
	}
	otherNode := old
	otherNode.NodeID = "other-worker"
	otherNode.OwnerKey = store.OwnerKey(otherNode)
	if err := cat.ReportExecution(ctx, otherNode, store.ExecutionReport{State: store.OwnerReady}); err != nil {
		t.Fatal(err)
	}
	if err := cat.PublishRoute(ctx, otherNode); !errors.Is(err, store.ErrStaleExecutionFence) {
		t.Fatal("competing worker replaced route in the same execution", err)
	}
	if _, err := cat.AdmitRoute(ctx, id, "in-flight"); err != nil {
		t.Fatal(err)
	}
	fail := store.ExecutionReport{State: store.OwnerFailed, Reason: "ArenaFS serving process exited"}
	if err := cat.ReportExecution(ctx, old, fail); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.AdmitRoute(ctx, id, "late"); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
	if err := cat.RenewAdmission(ctx, id, "in-flight"); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
	if err := cat.PublishRoute(ctx, old); !errors.Is(err, store.ErrStaleExecutionFence) {
		t.Fatal(err)
	}
	next := old
	next.ExecutionID++
	next.LifecycleID = "new"
	next.OwnerKey = store.OwnerKey(next)
	if err := cat.ReportExecution(ctx, next, store.ExecutionReport{State: store.OwnerReady}); err != nil {
		t.Fatal(err)
	}
	if err := cat.PublishRoute(ctx, next); err != nil {
		t.Fatal(err)
	}
	if err := cat.ReportExecution(ctx, old, fail); err != nil {
		t.Fatal(err)
	}
	if r, err := cat.AdmitRoute(ctx, id, "current"); err != nil || r.ExecutionID != 2 {
		t.Fatalf("new route=%v err=%v", r, err)
	}
}

func TestPlacementClaimReplaysAcrossSchedulingDecisions(t *testing.T) {
	check := func(t *testing.T, cat store.RuntimeCatalog) {
		ctx := context.Background()
		node := "worker-" + rand.Text()
		life := "life-" + rand.Text()
		slot := protocol.CarrierSlot{SlotID: "slot-" + rand.Text(), NodeID: node, Tier: "default", PodUID: "original"}
		if err := cat.RegisterIdleSlot(ctx, slot); err != nil {
			t.Fatal(err)
		}
		first, err := cat.ReserveIdleSlot(ctx, node, slot.Tier, life, true)
		if err != nil || !first.Cold {
			t.Fatal(first, err)
		}
		if err := cat.RegisterIdleSlot(ctx, slot); err != nil {
			t.Fatal(err)
		}
		if count, err := cat.CountIdleSlots(ctx, node, slot.Tier); err != nil || count != 0 {
			t.Fatal(count, err)
		}
		second, err := cat.ReserveIdleSlot(ctx, "other-"+node, slot.Tier, life, false)
		if err != nil || *second != *first {
			t.Fatal(second, err)
		}
		if err := cat.FinishReservation(ctx, life, true); err != nil {
			t.Fatal(err)
		}
		next, err := cat.ReserveIdleSlot(ctx, node, slot.Tier, "next-"+life, false)
		if err != nil || next.Slot != slot {
			t.Fatal(next, err)
		}
		if err := cat.FinishReservation(ctx, "next-"+life, false); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("memory", func(t *testing.T) { check(t, store.NewMemoryRuntimeCatalog()) })
	t.Run("redis", func(t *testing.T) {
		addr := os.Getenv("KONTINUE_TEST_REDIS")
		if addr == "" {
			t.Skip("KONTINUE_TEST_REDIS is unset")
		}
		cat := store.NewRedisRuntimeCatalog(addr, "", 0)
		defer cat.Close()
		check(t, cat)
	})
}

func TestColdCarrierGoesToWaitingLifecycle(t *testing.T) {
	check := func(t *testing.T, cat store.RuntimeCatalog) {
		ctx := context.Background()
		writer, err := cat.WriterID(ctx)
		if err != nil {
			t.Fatal(err)
		}
		life := fmt.Sprintf("cold-%d", time.Now().UnixNano())
		slot := protocol.CarrierSlot{SlotID: "slot-" + life, NodeID: "node-a", Tier: life}
		if err := cat.ExpectColdCarrier(ctx, life, slot.SlotID, time.Minute); err != nil {
			t.Fatal(err)
		}
		if _, err := cat.RegisterColdCarrier(ctx, slot, life, writer); err != nil {
			t.Fatal(err)
		}
		if _, err := cat.ReserveIdleSlot(ctx, slot.NodeID, slot.Tier, "other-"+life, false); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
			t.Fatalf("competing lifecycle claimed a dedicated Carrier: %v", err)
		}
		r, err := cat.ReserveIdleSlot(ctx, "node-b", slot.Tier, life, false)
		if err != nil || r.Slot != slot || !r.Cold {
			t.Fatalf("could not replay the dedicated reservation: %+v %v", r, err)
		}
		if err := cat.FinishReservation(ctx, life, false); err != nil {
			t.Fatal(err)
		}
		if _, err := cat.RegisterColdCarrier(ctx, slot, life, writer); err != nil {
			t.Fatal(err)
		}
		if _, err := cat.ClaimIdleSlot(ctx, slot.NodeID, slot.Tier); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
			t.Fatalf("discovery exposed a committed allocation: %v", err)
		}

		cancelled := "cancelled-" + life
		slot.SlotID = "slot-" + cancelled
		if err := cat.ExpectColdCarrier(ctx, cancelled, slot.SlotID, time.Minute); err != nil {
			t.Fatal(err)
		}
		if err := cat.FinishReservation(ctx, cancelled, true); err != nil {
			t.Fatal(err)
		}
		if _, err := cat.RegisterColdCarrier(ctx, slot, cancelled, writer); err != nil {
			t.Fatal(err)
		}
		shared, err := cat.ClaimIdleSlot(ctx, slot.NodeID, slot.Tier)
		if err != nil || *shared != slot {
			t.Fatalf("late registration did not return to the shared pool: %+v %v", shared, err)
		}

		early := "network-" + life
		slot.SlotID = "slot-" + early
		slot.NetworkReadyOnly = true
		if published, err := cat.RegisterColdCarrier(ctx, slot, early, writer); err != nil || published {
			t.Fatalf("published a network-only Carrier without a matching expectation: %t %v", published, err)
		}
		if err := cat.ExpectColdCarrier(ctx, early, slot.SlotID, time.Minute); err != nil {
			t.Fatal(err)
		}
		if published, err := cat.RegisterColdCarrier(ctx, slot, early, writer); err != nil || !published {
			t.Fatalf("did not reserve the expected network-only Carrier: %t %v", published, err)
		}
		if err := cat.FinishReservation(ctx, early, true); err != nil {
			t.Fatal(err)
		}
		if _, err := cat.ClaimIdleSlot(ctx, slot.NodeID, slot.Tier); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
			t.Fatalf("cancellation exposed a network-only Carrier to the shared pool: %v", err)
		}
		slot.NetworkReadyOnly = false
		if published, err := cat.RegisterColdCarrier(ctx, slot, early, writer); err != nil || !published {
			t.Fatalf("the completed placeholder could not be discovered after cancellation: %t %v", published, err)
		}
	}
	t.Run("memory", func(t *testing.T) { check(t, store.NewMemoryRuntimeCatalog()) })
	t.Run("redis", func(t *testing.T) {
		addr := os.Getenv("KONTINUE_TEST_REDIS")
		if addr == "" {
			t.Skip("KONTINUE_TEST_REDIS is unset")
		}
		cat := store.NewRedisRuntimeCatalog(addr, "", 0)
		defer cat.Close()
		check(t, cat)
	})
}

func TestIdleCarrierRemovalIsFencedByPodIdentity(t *testing.T) {
	check := func(t *testing.T, cat store.RuntimeCatalog) {
		ctx := context.Background()
		old := protocol.CarrierSlot{SlotID: "slot-" + rand.Text(), NodeID: "node", Tier: rand.Text(), PodUID: "uid-1", PodSandboxID: "cri-1"}
		replacement := old
		replacement.PodUID, replacement.PodSandboxID = "uid-2", "cri-2"
		for _, slot := range []protocol.CarrierSlot{old, replacement} {
			if err := cat.RegisterIdleSlot(ctx, slot); err != nil {
				t.Fatal(err)
			}
		}
		if err := cat.RemoveIdleSlot(ctx, old); err != nil {
			t.Fatal(err)
		}
		// Kubelet can also recreate the CRI sandbox under the same Pod UID.
		oldRuntime := replacement
		oldRuntime.PodSandboxID = "previous-cri"
		if err := cat.RemoveIdleSlot(ctx, oldRuntime); err != nil {
			t.Fatal(err)
		}
		if count, err := cat.CountIdleSlots(ctx, old.NodeID, old.Tier); err != nil || count != 1 {
			t.Fatalf("stale withdrawal removed the replacement: count=%d err=%v", count, err)
		}
		if err := cat.RemoveIdleSlot(ctx, replacement); err != nil {
			t.Fatal(err)
		}
		if _, err := cat.ClaimIdleSlot(ctx, old.NodeID, old.Tier); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
			t.Fatalf("current Carrier is still claimable: %v", err)
		}
	}
	t.Run("memory", func(t *testing.T) { check(t, store.NewMemoryRuntimeCatalog()) })
	t.Run("redis", func(t *testing.T) {
		addr := os.Getenv("KONTINUE_TEST_REDIS")
		if addr == "" {
			t.Skip("KONTINUE_TEST_REDIS is unset")
		}
		cat := store.NewRedisRuntimeCatalog(addr, "", 0)
		defer cat.Close()
		check(t, cat)
	})
}

func TestRedisReserveSkipsIdleMembersWithoutMetadata(t *testing.T) {
	addr := os.Getenv("KONTINUE_TEST_REDIS")
	if addr == "" {
		t.Skip("KONTINUE_TEST_REDIS is unset")
	}

	ctx := context.Background()
	nodeID := "stale-node-" + rand.Text()
	tier := "stale-tier-" + rand.Text()
	valid := protocol.CarrierSlot{SlotID: "valid-" + rand.Text(), NodeID: nodeID, Tier: tier}
	poolKey := protocol.IdlePoolKey(nodeID, tier)
	metaKey := protocol.CarrierMetaKey(valid.SlotID)
	usedKey := "kt:carrier:used:" + valid.SlotID
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	defer rdb.Del(ctx, poolKey, "kt:pool-writer:"+poolKey, metaKey, usedKey)
	cat := store.NewRedisRuntimeCatalog(addr, "", 0)
	defer cat.Close()
	if err := cat.RegisterIdleSlot(ctx, valid); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Del(ctx, metaKey).Err(); err != nil {
		t.Fatal(err)
	}

	stale := make([]any, 128)
	for i := range stale {
		stale[i] = fmt.Sprintf("stale-%d", i)
	}
	if err := rdb.SAdd(ctx, poolKey, stale...).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.ReserveIdleSlot(ctx, nodeID, tier, "", false); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
		t.Fatalf("stale pool members produced reservation: %v", err)
	}
	if count, err := cat.CountIdleSlots(ctx, nodeID, tier); err != nil || count != 0 {
		t.Fatalf("stale pool members remained after reservation: count=%d err=%v", count, err)
	}
	if err := cat.RegisterIdleSlot(ctx, valid); err != nil {
		t.Fatal(err)
	}
	reservation, err := cat.ReserveIdleSlot(ctx, nodeID, tier, "", false)
	if err != nil {
		t.Fatalf("reserve with stale pool members: %v", err)
	}
	if reservation.Slot.SlotID != valid.SlotID {
		t.Fatalf("reserved slot %q, want %q", reservation.Slot.SlotID, valid.SlotID)
	}
}
