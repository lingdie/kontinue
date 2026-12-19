package apiserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	api "github.com/kontinue-sh/kontinue/pkg/apis/kontinue/v1alpha1"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type poolTestServer struct {
	mu        sync.Mutex
	status    int
	noGroup   bool
	node      corev1.Node
	policies  []api.SandboxPool
	lists     int
	pods      corev1.PodList
	onPodList func(context.Context)
}

func newPoolTest(t *testing.T) (*CarrierPoolReplenisher, *poolTestServer) {
	t.Helper()
	return newPoolTestInNamespace(t, "pool", "pool")
}

func newPoolTestInNamespace(t *testing.T, configured, expected string) (*CarrierPoolReplenisher, *poolTestServer) {
	t.Helper()
	catalog := store.NewMemoryRuntimeCatalog()
	if err := catalog.UpsertNodeHeartbeat(t.Context(), protocol.NodeHeartbeat{NodeID: "worker"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	f := &poolTestServer{status: http.StatusOK}
	f.node.Labels = map[string]string{"zone": "west", "type": "cpu"}
	f.node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		out := json.NewEncoder(w)
		switch r.Method + " " + r.URL.Path {
		case "GET /apis/kontinue.sh/v1alpha1/namespaces/" + expected + "/sandboxpools":
			f.lists++
			w.WriteHeader(f.status)
			if f.status == http.StatusOK {
				_ = out.Encode(api.SandboxPoolList{TypeMeta: metav1.TypeMeta{APIVersion: api.GroupVersion.String(), Kind: "SandboxPoolList"}, Items: f.policies})
			}
		case "GET /apis/kontinue.sh/v1alpha1":
			if f.noGroup {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = out.Encode(metav1.APIResourceList{GroupVersion: api.GroupVersion.String()})
		case "GET /api/v1/nodes/worker", "GET /api/v1/nodes/worker2":
			_ = out.Encode(f.node)
		case "GET /api/v1/namespaces/" + expected + "/pods":
			if f.onPodList != nil {
				f.onPodList(r.Context())
			}
			_ = out.Encode(f.pods)
		case "POST /api/v1/namespaces/" + expected + "/pods":
			var pod corev1.Pod
			if err := json.NewDecoder(r.Body).Decode(&pod); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			f.pods.Items = append(f.pods.Items, pod)
			_ = out.Encode(pod)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	config := &rest.Config{Host: server.URL, QPS: 100, Burst: 100}
	kube := kubernetes.NewForConfigOrDie(config)
	pools := dynamic.NewForConfigOrDie(config).Resource(api.GroupVersion.WithResource("sandboxpools"))
	cfg := ReplenisherConfig{
		Namespace: configured, Pools: pools, MinIdlePerNode: 2, IdleBurstBuffer: 1,
		// Allow the entire target to start in one sweep in policy tests.
		IdleRefillLimit: 10, PollInterval: time.Minute,
	}
	return NewCarrierPoolReplenisher(kube, catalog, cfg), f
}

func (f *poolTestServer) check(t *testing.T, lists, creates int) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lists != lists || len(f.pods.Items) != creates {
		t.Fatalf("lists=%d creates=%d, want %d and %d", f.lists, len(f.pods.Items), lists, creates)
	}
}

func poolPolicy(target int32, selector map[string]string) api.SandboxPool {
	return api.SandboxPool{Spec: api.SandboxPoolSpec{TargetIdlePerNode: target, NodeSelector: selector}}
}

func TestSandboxPoolNodeReconciliation(t *testing.T) {
	all := poolPolicy(1, nil)
	selected := poolPolicy(8, map[string]string{"zone": "west", "type": "cpu"})
	paused := poolPolicy(0, nil)
	deleting := selected
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	for _, tc := range []struct {
		name              string
		status            int
		policies          []api.SandboxPool
		noGroup, cordoned bool
		want              int
	}{
		{name: "missing CRD", status: 404, want: 3},
		{name: "empty", status: 200, policies: []api.SandboxPool{}, want: 3},
		{name: "temporary failure", status: 503},
		{name: "forbidden without CRD", status: 403, noGroup: true, want: 3},
		{name: "denied", status: 403},
		{name: "paused", status: 200, policies: []api.SandboxPool{paused}},
		{name: "below CLI", status: 200, policies: []api.SandboxPool{all}, want: 1},
		{name: "overlap", status: 200, policies: []api.SandboxPool{all, selected, paused}, want: 8},
		{name: "reverse", status: 200, policies: []api.SandboxPool{selected, all}, want: 8},
		{name: "partial match", status: 200, policies: []api.SandboxPool{poolPolicy(8, map[string]string{"zone": "west", "type": "other"})}, want: 3},
		{name: "cordoned", status: 200, policies: []api.SandboxPool{selected}, cordoned: true},
		{name: "deleting", status: 200, policies: []api.SandboxPool{deleting}, want: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, f := newPoolTest(t)
			f.mu.Lock()
			f.status, f.policies, f.noGroup, f.node.Spec.Unschedulable = tc.status, tc.policies, tc.noGroup, tc.cordoned
			f.mu.Unlock()
			// A new leader must count previously submitted Pods on either path.
			for pass := range 2 {
				r = NewCarrierPoolReplenisher(r.kube, r.catalog, r.cfg)
				if pass == 0 {
					r.reconcilePoolChanges(t.Context(), map[string]bool{"worker": true})
				} else {
					r.reconcilePoolWatermarks(t.Context())
				}
				r.reconcilePoolChanges(t.Context(), map[string]bool{"worker": true})
				f.check(t, pass+1, tc.want)
			}
		})
	}
}

func TestSandboxPoolRefreshAndRefillLimit(t *testing.T) {
	ctx := t.Context()
	r, f := newPoolTest(t)
	r.cfg.IdleRefillLimit = 2
	set := func(status int, policies ...api.SandboxPool) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.status, f.policies = status, policies
	}
	event := func() { r.reconcilePoolChanges(ctx, map[string]bool{"worker": true}) }
	set(200, poolPolicy(8, nil))
	for range 3 {
		if err := r.catalog.RegisterIdleSlot(ctx, protocol.CarrierSlot{NodeID: "worker", SlotID: randHex(6), Tier: protocol.DefaultCarrierTier}); err != nil {
			t.Fatal(err)
		}
	}
	// Existing idle slots already meet the CLI target. Only two new spares
	// may start, including on repeated hints before either is published.
	r.reconcilePoolWatermarks(ctx)
	event()
	f.check(t, 1, 2)
	f.mu.Lock()
	first := f.pods.Items[0].Name
	f.mu.Unlock()
	if err := r.catalog.RegisterIdleSlot(ctx, protocol.CarrierSlot{NodeID: "worker", SlotID: "slot-" + first, Tier: protocol.DefaultCarrierTier}); err != nil {
		t.Fatal(err)
	}
	set(503)
	r.reconcilePoolWatermarks(ctx)
	event()
	f.check(t, 2, 2)
	// After cache expiry, an event can recover even if this replica missed a sweep.
	set(200, poolPolicy(8, nil))
	r.policies.expires = time.Time{}
	event()
	f.check(t, 3, 3)
	set(200, poolPolicy(0, nil))
	r.reconcilePoolWatermarks(ctx)
	event()
	f.check(t, 4, 3)
}

func TestSandboxPoolHeartbeatExpiresDuringRefill(t *testing.T) {
	ctx := t.Context()
	r, f := newPoolTest(t)
	f.mu.Lock()
	f.policies = []api.SandboxPool{poolPolicy(1, nil)}
	f.onPodList = func(context.Context) {
		if err := r.catalog.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: "worker"}, -time.Second); err != nil {
			t.Error(err)
		}
	}
	f.mu.Unlock()
	r.reconcilePoolWatermarks(ctx)
	f.check(t, 1, 0)
	f.mu.Lock()
	f.onPodList = nil
	f.mu.Unlock()
	if err := r.catalog.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: "worker"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	r.reconcilePoolChanges(ctx, map[string]bool{"worker": true})
	f.check(t, 1, 1)
}

func TestSandboxPoolEmptyNamespaceUsesDefaultForPoliciesAndPods(t *testing.T) {
	r, f := newPoolTestInNamespace(t, "", "default")
	f.mu.Lock()
	f.policies = []api.SandboxPool{poolPolicy(1, nil)}
	f.mu.Unlock()
	r.reconcilePoolWatermarks(t.Context())
	f.check(t, 1, 1)
}

func TestSandboxPoolExpiryDuringEventBatch(t *testing.T) {
	ctx := t.Context()
	r, f := newPoolTest(t)
	if err := r.catalog.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: "worker2"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	r.cfg.PollInterval = 250 * time.Millisecond
	f.mu.Lock()
	f.policies = []api.SandboxPool{poolPolicy(1, nil)}
	f.onPodList = func(request context.Context) {
		// Pause refill while the first node is still computing its deficit.
		f.onPodList = nil
		f.policies = []api.SandboxPool{poolPolicy(0, nil)}
		select {
		case <-request.Done():
		case <-time.After(3 * time.Second):
			t.Error("Pod list outlived the policy snapshot")
		}
	}
	f.mu.Unlock()

	pending := map[string]bool{"worker": true, "worker2": true}
	r.reconcilePoolChanges(ctx, pending)
	f.check(t, 1, 0)
	if len(pending) != 2 {
		t.Fatalf("interrupted batch lost pending nodes: %v", pending)
	}
	r.reconcilePoolChanges(ctx, pending)
	f.check(t, 2, 0)
	if len(pending) != 0 {
		t.Fatalf("pending nodes after policy refresh: %v", pending)
	}
}

// Model a policy change while a full sweep is waiting for the node list.
type slowPoolCatalog struct {
	store.RuntimeCatalog
	onList func()
}

func (c slowPoolCatalog) ListHealthyNodes(ctx context.Context) ([]protocol.NodeHeartbeat, error) {
	c.onList()
	return c.RuntimeCatalog.ListHealthyNodes(ctx)
}

func TestSandboxPoolRefreshDuringSweep(t *testing.T) {
	for _, tc := range []struct {
		name         string
		status, want int
	}{
		{name: "new target", status: http.StatusOK, want: 2},
		{name: "refresh failed", status: http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, f := newPoolTest(t)
			r.catalog = slowPoolCatalog{RuntimeCatalog: r.catalog, onList: func() {
				// Expire the snapshot before any workers are launched.
				r.policies.expires = time.Time{}
				f.mu.Lock()
				defer f.mu.Unlock()
				f.status, f.policies = tc.status, []api.SandboxPool{poolPolicy(2, nil)}
			}}
			r.reconcilePoolWatermarks(t.Context())
			f.check(t, 2, tc.want)
		})
	}
}

func TestAdaptiveDemand(t *testing.T) {
	for _, tc := range []struct {
		name   string
		extra  int
		policy []api.SandboxPool
		want   int
	}{
		{"disabled", 0, nil, 3}, {"one burst", 2, nil, 3}, {"explicit", 2, []api.SandboxPool{poolPolicy(1, nil)}, 1}, {"paused", 2, []api.SandboxPool{poolPolicy(0, nil)}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, f := newPoolTest(t)
			f.policies = tc.policy
			r.cfg.AdaptiveIdleExtra = tc.extra
			r.catalog.EnablePoolDemand()
			for i := range 6 {
				id := string(rune('a' + i))
				if err := r.catalog.RegisterIdleSlot(ctx, protocol.CarrierSlot{SlotID: id, NodeID: "worker", Tier: protocol.DefaultCarrierTier}); err != nil {
					t.Fatal(err)
				}
				for range 2 {
					if _, err := r.catalog.ReserveIdleSlot(ctx, "worker", "", id); err != nil {
						t.Fatal(err)
					}
				}
			}
			if n, _ := r.catalog.PoolDemand(ctx, "worker"); n.Total() != 6 {
				t.Fatal(n)
			}
			r.reconcilePoolWatermarks(ctx)
			f.check(t, 1, tc.want)
			r.reconcilePoolWatermarks(ctx)
			f.check(t, 2, tc.want)
		})
	}
}

func TestDiskPressureOverridesReady(t *testing.T) {
	r, f := newPoolTest(t)
	f.node.Status.Conditions = append(f.node.Status.Conditions, corev1.NodeCondition{Type: corev1.NodeDiskPressure, Status: corev1.ConditionTrue})
	r.reconcilePoolWatermarks(t.Context())
	f.check(t, 1, 0)
}

func TestAdaptiveRefillRampsAndFalls(t *testing.T) {
	for _, tc := range []struct{ idle, previous, recent, target, limit, active int }{
		{19, 2, 2, 20, 2, 1}, {17, 5, 5, 20, 3, 1}, {17, 0, 22, 20, 3, 1}, {17, 7, 8, 24, 4, 3}, {17, 7, 9, 26, 5, 3},
		{14, 5, 11, 26, 6, 4}, {14, 11, 5, 26, 6, 4}, {19, 1, 30, 20, 2, 1}, {0, 15, 17, 28, 6, 4}, {1, 0, 3, 20, 6, 4}, {24, 0, 0, 20, 2, 1},
	} {
		target, limits := adaptiveRefill(20, tc.idle, store.DemandWindow{Previous: tc.previous, Recent: tc.recent}, 8, refillLimits{6, 4})
		if target != tc.target || limits != (refillLimits{tc.limit, tc.active}) {
			t.Fatalf("%+v got %d %+v", tc, target, limits)
		}
	}
}

func TestAdaptiveStartingHintsAndLatePublication(t *testing.T) {
	r, f := newPoolTest(t)
	r.cfg.AdaptiveIdleExtra = 8
	ctx := t.Context()
	scans := 0
	f.onPodList = func(context.Context) { scans++ }
	event := func() { r.reconcilePoolChanges(ctx, map[string]bool{"worker": true}) }
	for range 20 {
		event()
	}
	f.mu.Lock()
	if scans != 1 {
		t.Errorf("scans=%d", scans)
	}
	id := "slot-" + f.pods.Items[0].Name
	f.mu.Unlock()
	if err := r.catalog.RegisterIdleSlot(ctx, protocol.CarrierSlot{NodeID: "worker", Tier: protocol.DefaultCarrierTier, SlotID: id}); err != nil {
		t.Fatal(err)
	}
	res, err := r.AllocateColdCarrierSlot(ctx, protocol.NodeHeartbeat{NodeID: "worker"}, protocol.DefaultCarrierTier, "late", false, nil)
	if err != nil || res.Slot.SlotID != id {
		t.Fatal(res, err)
	}
	f.check(t, 1, 3)
	event()
	f.check(t, 1, 4)
}

func TestColdIntentsReserveStartupBudget(t *testing.T) {
	r, f := newPoolTest(t)
	r.cfg.AdaptiveIdleExtra = 8
	r.cfg.ActiveRefillLimit = 3
	for _, life := range []string{"one", "two", "three"} {
		if err := r.catalog.ExpectColdCarrier(t.Context(), life, "worker", protocol.DefaultCarrierTier, life, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	r.reconcilePoolWatermarks(t.Context())
	f.check(t, 1, 1)
}

func TestStartingHintsNeverGrantCapacity(t *testing.T) {
	r, f := newPoolTest(t)
	r.cfg.AdaptiveIdleExtra = 8
	ctx := t.Context()
	f.node.Spec.Unschedulable = true
	event := func() { r.reconcilePoolChanges(ctx, map[string]bool{"worker": true}) }
	event()
	f.check(t, 1, 0)
	f.mu.Lock()
	f.node.Spec.Unschedulable = false
	f.mu.Unlock()
	event()
	f.check(t, 1, 3)
	next := NewCarrierPoolReplenisher(r.kube, r.catalog, r.cfg)
	next.reconcilePoolWatermarks(ctx)
	f.check(t, 2, 3)
	f.mu.Lock()
	f.pods.Items = nil
	f.mu.Unlock()
	event()
	f.check(t, 2, 0)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	r.reconcilePoolWatermarks(cancelled)
	r.reconcilePoolWatermarks(ctx)
	f.mu.Lock()
	if len(f.pods.Items) != 3 {
		t.Error("failed to repair deleted Pods")
	}
	f.pods.Items = nil
	f.policies = []api.SandboxPool{poolPolicy(0, nil)}
	f.mu.Unlock()
	r.reconcilePoolWatermarks(ctx)
	event()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.pods.Items) != 0 {
		t.Error("zero policy ignored")
	}
}

func TestRefillBusyExpires(t *testing.T) {
	r, _ := newPoolTest(t)
	for _, tc := range []struct {
		n    int
		ttl  time.Duration
		want bool
	}{{1, time.Minute, false}, {3, time.Minute, true}, {3, -time.Second, false}} {
		r.starting.Store("worker", startHint{ids: make([]string, tc.n), expires: time.Now().Add(tc.ttl)})
		if r.refillBusy("worker") != tc.want {
			t.Fatal(tc)
		}
	}
}
