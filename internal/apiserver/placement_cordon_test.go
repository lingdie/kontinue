package apiserver

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestKubernetesEligibilityAndAssignmentReplay(t *testing.T) {
	ctx := t.Context()
	var fenced atomic.Bool
	var creates atomic.Int32
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != "GET" {
			creates.Add(1)
			w.WriteHeader(500)
			return
		}
		id := path.Base(r.URL.Path)
		node := corev1.Node{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
			ObjectMeta: metav1.ObjectMeta{Name: id},
		}
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		switch id {
		case "origin":
			node.Spec.Unschedulable = fenced.Load()
		case "target":
			node.Spec.Taints = []corev1.Taint{{Key: "dedicated", Value: "kontinue-sandbox", Effect: corev1.TaintEffectNoSchedule}}
		case "deleting":
			now := metav1.Now()
			node.DeletionTimestamp = &now
		case "joining":
			node.Status.Conditions = nil
		case "unready":
			node.Status.Conditions[0].Status = corev1.ConditionUnknown
		case "other":
			node.Spec.Taints = []corev1.Taint{{Key: "dedicated", Value: "something-else", Effect: corev1.TaintEffectNoSchedule}}
		case "evict":
			node.Spec.Taints = []corev1.Taint{{Key: "dedicated", Value: "kontinue-sandbox", Effect: corev1.TaintEffectNoExecute}}
		case "missing":
			http.Error(w, "missing", http.StatusNotFound)
			return
		case "offline":
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(node)
	}))
	defer kube.Close()
	client, err := kubernetes.NewForConfig(&rest.Config{Host: kube.URL})
	if err != nil {
		t.Fatal(err)
	}
	cat := store.NewMemoryRuntimeCatalog()
	pool := NewCarrierPoolReplenisher(client, cat, ReplenisherConfig{})
	for _, n := range []string{"origin", "target", "deleting", "joining", "unready", "other", "evict", "missing", "offline"} {
		ok, err := pool.NodeAvailable(ctx, n)
		if ok != (n == "origin" || n == "target") || (err != nil) != (n == "offline") {
			t.Fatalf("eligibility %s = %v, %v", n, ok, err)
		}
	}
	for _, n := range []string{"origin", "target"} {
		if err := cat.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: n}, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	for _, slot := range []protocol.CarrierSlot{{SlotID: "original", NodeID: "origin"}, {SlotID: "spare", NodeID: "origin"}, {SlotID: "alternate", NodeID: "target"}} {
		if err := cat.RegisterIdleSlot(ctx, slot); err != nil {
			t.Fatal(err)
		}
	}
	engine := NewPlacementEngine(cat, pool)
	req := PlacementRequest{OriginNodeID: "origin", LifecycleID: "existing"}
	old, err := engine.SelectAndClaimSlot(ctx, req)
	if err != nil || old.Node.NodeID != "origin" {
		t.Fatalf("initial placement: %v, %v", old, err)
	}
	fenced.Store(true)
	replay, err := engine.SelectAndClaimSlot(ctx, req)
	if err != nil || replay.Slot.SlotID != old.Slot.SlotID {
		t.Fatalf("changed existing reservation: %v, %v", replay, err)
	}
	req.LifecycleID = "new"
	placed, err := engine.SelectAndClaimSlot(ctx, req)
	if err != nil || placed.Node.NodeID != "target" {
		t.Fatalf("new placement: %v, %v", placed, err)
	}
	if _, _, err := pool.createDirectBoundPod(ctx, "origin", "default", "cold-new"); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
		t.Fatalf("cold placement on cordon: %v", err)
	}
	if got, err := cat.ExpectedColdCarrier(ctx, "cold-new"); err != nil || got != "" {
		t.Fatalf("uncreated Pod has reservation %q, %v", got, err)
	}
	if _, err := pool.reservedCarrier(ctx, "unassigned"); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
		t.Fatalf("used a shared warm slot on a cordoned node: %v", err)
	}
	if err := cat.ExpectColdCarrier(ctx, "pending", "origin", protocol.DefaultCarrierTier, "slot-p", time.Minute); err != nil {
		t.Fatal(err)
	}
	writer, err := cat.WriterID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if published, err := cat.RegisterColdCarrier(ctx, protocol.CarrierSlot{NodeID: "origin", SlotID: "slot-p", NetworkReadyOnly: true}, "pending", writer); !published || err != nil {
		t.Fatalf("cold discovery: %v, %v", published, err)
	}
	if pending, err := pool.reservedCarrier(ctx, "pending"); err != nil || pending.Slot.SlotID != "slot-p" {
		t.Fatalf("cold replay: %v, %v", pending, err)
	}
	fenced.Store(false)
	req.LifecycleID = "after"
	unblocked, err := engine.SelectAndClaimSlot(ctx, req)
	if err != nil || unblocked.Node.NodeID != "origin" || creates.Load() != 0 {
		t.Fatalf("uncordon: %v, %v, creates=%d", unblocked, err, creates.Load())
	}
}
