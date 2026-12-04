package apiserver

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestNewCarrierPodHasNoSleepCommand(t *testing.T) {
	pod := newCarrierPod("kontinue-sandboxes", "ghcr.io/lingdie/kontinue/carrier:dev", "worker-1", protocol.DefaultCarrierTier)
	if len(pod.Spec.Containers) != 1 {
		t.Fatalf("expected 1 container, got %d", len(pod.Spec.Containers))
	}
	c := pod.Spec.Containers[0]
	if len(c.Command) != 0 || len(c.Args) != 0 {
		t.Fatalf("carrier must use image ENTRYPOINT only; got command=%v args=%v", c.Command, c.Args)
	}
	if c.Image != "ghcr.io/lingdie/kontinue/carrier:dev" {
		t.Fatalf("unexpected image %q", c.Image)
	}
	if c.Resources.Requests.Memory().IsZero() {
		t.Fatal("expected memory request")
	}
	if c.SecurityContext == nil || c.SecurityContext.RunAsUser == nil || *c.SecurityContext.RunAsUser != 65535 {
		t.Fatal("expected non-root uid 65535")
	}
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Fatal("carrier must not mount a service account token")
	}
}

func TestReplenisherTargetIdleIncludesBurstBuffer(t *testing.T) {
	r := NewCarrierPoolReplenisher(nil, nil, ReplenisherConfig{
		MinIdlePerNode:  6,
		IdleBurstBuffer: 2,
		ColdBurstExtra:  0,
	})
	if got := r.TargetIdlePerNode(); got != 8 {
		t.Fatalf("TargetIdlePerNode=%d want 8", got)
	}
	if r.cfg.ColdBurstExtra != 0 {
		t.Fatalf("ColdBurstExtra=%d want 0", r.cfg.ColdBurstExtra)
	}
}

func TestNodeActivatingUsesPendingPlacement(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := t.Context()
		node := rand.Text()
		slot := protocol.CarrierSlot{NodeID: node}
		sb := &store.SandboxRecord{SandboxID: rand.Text(), State: store.SandboxStateCreating, CurrentNodeID: node}
		if err := meta.CreateSandbox(ctx, sb); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteSandbox(context.Background(), sb.SandboxID) })
		check := func(id string, want bool) {
			t.Helper()
			active, err := meta.NodeActivating(ctx, id)
			if err != nil || active != want {
				t.Fatalf("NodeActivating(%q) = %t, %v; want %t", id, active, err, want)
			}
		}
		check(node, false)
		sb.PendingPlacement = &store.ActivationPlacement{Slot: slot}
		for _, state := range []store.SandboxState{store.SandboxStateCreating, store.SandboxStateResuming, store.SandboxStateRunning} {
			sb.State = state
			if err := meta.SaveSandbox(ctx, sb); err != nil {
				t.Fatal(err)
			}
			check(node, state != store.SandboxStateRunning)
			check(node+"-other", false)
		}
		tpl := &store.TemplateRecord{TemplateID: rand.Text(), Phase: "Starting", Build: &store.TemplateBuild{Slot: slot}}
		if err := meta.CreateTemplate(ctx, tpl); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteTemplate(context.Background(), tpl.TemplateID) })
		check(node, true)
		tpl.Phase = store.TemplateCapturing
		if err := meta.SaveTemplateBuild(ctx, tpl); err != nil {
			t.Fatal(err)
		}
		check(node, false)
	})
}

func TestActiveRefillAccountsForStartingPodsAcrossTiersAndSweeps(t *testing.T) {
	ctx := t.Context()
	meta := store.NewMemoryMetadataStore()
	catalog := store.NewMemoryRuntimeCatalog()
	for _, node := range []string{"busy", "idle"} {
		if err := catalog.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: node}, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	sb := &store.SandboxRecord{SandboxID: "foreground", State: store.SandboxStateCreating, PendingPlacement: &store.ActivationPlacement{Slot: protocol.CarrierSlot{NodeID: "busy"}}}
	if err := meta.CreateSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}

	other := newCarrierPod("pool", "", "busy", "other-tier")
	releasing := newCarrierPod("pool", "", "busy", protocol.DefaultCarrierTier)
	now := metav1.Now()
	releasing.DeletionTimestamp = &now
	failed := newCarrierPod("pool", "", "busy", protocol.DefaultCarrierTier)
	failed.Status.Phase = corev1.PodFailed
	ready := newCarrierPod("pool", "", "busy", protocol.DefaultCarrierTier)
	ready.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	var mu sync.Mutex
	pods := map[string][]corev1.Pod{"busy": {*other, *releasing, *failed, *ready}}
	created := map[string]int{}
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/"):
			node := corev1.Node{Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}
			_ = json.NewEncoder(w).Encode(node)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/pool/pods":
			query := r.URL.Query()
			if query.Get("labelSelector") != protocol.LabelRole+"="+protocol.RoleCarrierPod+",!"+protocol.LabelColdLifecycle {
				t.Errorf("unexpected spare Pod selector %s", query.Get("labelSelector"))
			}
			node := strings.TrimPrefix(query.Get("fieldSelector"), "spec.nodeName=")
			_ = json.NewEncoder(w).Encode(corev1.PodList{Items: pods[node]})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/pool/pods":
			var pod corev1.Pod
			if err := json.NewDecoder(r.Body).Decode(&pod); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			node := pod.Spec.NodeName
			pods[node] = append(pods[node], pod)
			created[node]++
			_ = json.NewEncoder(w).Encode(pod)
		default:
			http.NotFound(w, r)
		}
	}))
	defer api.Close()
	kube, err := kubernetes.NewForConfig(&rest.Config{Host: api.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}, QPS: 100, Burst: 100})
	if err != nil {
		t.Fatal(err)
	}
	cfg := ReplenisherConfig{Namespace: "pool", MinIdlePerNode: 5, ActiveRefillLimit: 2, Leader: meta}
	pool := NewCarrierPoolReplenisher(kube, catalog, cfg)
	check := func(wantBusy, wantIdle int) {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if created["busy"] != wantBusy || created["idle"] != wantIdle {
			t.Fatalf("Pod creates = %v; want busy=%d idle=%d", created, wantBusy, wantIdle)
		}
	}
	pool.reconcilePoolWatermarks(ctx)
	check(1, 5)
	// A new leader and an optional cold-burst spare must see the same starting Pods.
	pool = NewCarrierPoolReplenisher(kube, catalog, cfg)
	pool.reconcilePoolWatermarks(ctx)
	pool.createSpares(ctx, "busy", "other-tier", 2, false)
	check(1, 5)
	mu.Lock()
	pods["busy"][0].Status.Conditions = ready.Status.Conditions
	mu.Unlock()
	pool.reconcilePoolWatermarks(ctx)
	check(2, 5)
	sb.State = store.SandboxStateRunning
	if err := meta.SaveSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	pool.reconcilePoolWatermarks(ctx)
	check(5, 5)

	sb.State = store.SandboxStateResuming
	if err := meta.SaveSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	// Even when starting spares exhaust the budget, a cold request submits its
	// dedicated Pod before entering its normal registration wait.
	_, err = pool.AllocateColdCarrierSlot(ctx, protocol.NodeHeartbeat{NodeID: "busy"}, "cold-tier", "cold-life", false, func(context.Context, func(context.Context) error) error {
		return context.Canceled
	})
	if err != context.Canceled {
		t.Fatalf("cold request did not reach its registration wait: %v", err)
	}
	check(6, 5)
	if slot, err := catalog.ExpectedColdCarrier(ctx, "cold-life"); slot == "" || err != nil {
		t.Fatalf("missing dedicated cold reservation: %q, %v", slot, err)
	}
}
