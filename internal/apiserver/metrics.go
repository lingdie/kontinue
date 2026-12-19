package apiserver

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	sandboxes, err := s.cfg.Meta.ListSandboxes(r.Context())
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	counts := make(map[store.SandboxState]int)
	for _, sandbox := range sandboxes {
		if visible(r.Context(), sandbox.TenantID) {
			counts[sandbox.State]++
		}
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	for _, state := range []store.SandboxState{store.SandboxStateCreating, store.SandboxStateRunning, store.SandboxStateSuspended, store.SandboxStateFailed} {
		fmt.Fprintf(w, "kontinue_sandboxes{state=%q} %d\n", state, counts[state])
	}
	volumes, err := s.cfg.Meta.ListVolumes(r.Context())
	if err == nil {
		count := 0
		for _, volume := range volumes {
			if visible(r.Context(), volume.TenantID) {
				count++
			}
		}
		fmt.Fprintf(w, "kontinue_volumes %d\n", count)
	}
}

func (s *Server) recordAllocation(kind string) {
	counter, _ := s.allocations.LoadOrStore(kind, new(atomic.Uint64))
	counter.(*atomic.Uint64).Add(1)
}

// Node gauges describe shared state. Counters and histograms are local to
// each API replica. Never expose cluster-wide capacity on tenant endpoints.
func (s *Server) carrierMetrics(w http.ResponseWriter, req *http.Request) {
	r := s.cfg.Replenisher
	if r == nil || r.kube == nil {
		http.NotFound(w, req)
		return
	}
	ctx := req.Context()
	nodes, err := r.catalog.ListHealthyNodes(ctx)
	if err != nil {
		http.Error(w, "catalog unavailable", http.StatusServiceUnavailable)
		return
	}
	var out strings.Builder
	for _, node := range nodes {
		state, err := r.poolState(ctx, node.NodeID, protocol.DefaultCarrierTier)
		if err != nil {
			http.Error(w, "pool unavailable", http.StatusServiceUnavailable)
			return
		}
		if target, ok := r.targets.Load(node.NodeID); ok {
			fmt.Fprintf(&out, "kontinue_carrier_idle_target{node=%q} %d\n", node.NodeID, target)
		}
		fmt.Fprintf(&out, "kontinue_carrier_cold_requests{node=%q} %d\n", node.NodeID, state.requests)
		fmt.Fprintf(&out, "kontinue_carrier_spares_starting{node=%q} %d\n", node.NodeID, state.starting)
		fmt.Fprintf(&out, "kontinue_carrier_idle{node=%q} %d\n", node.NodeID, state.idle)
	}
	fmt.Fprintln(&out, "# TYPE kontinue_carrier_allocations_total counter")
	for _, kind := range []string{store.AllocationWarm, store.AllocationDedicated, store.AllocationAlternative} {
		var n uint64
		if v, ok := s.allocations.Load(kind); ok {
			n = v.(*atomic.Uint64).Load()
		}
		fmt.Fprintf(&out, "kontinue_carrier_allocations_total{allocation=%q} %d\n", kind, n)
	}
	fmt.Fprintf(&out, "kontinue_carrier_spare_waits_total %d\n", r.waiters.joined.Load())
	fmt.Fprintf(&out, "kontinue_carrier_spare_wakes_total %d\n", r.waiters.ready.Load())
	r.refillTime.Write(&out, "kontinue_carrier_refill_seconds")
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	io.WriteString(w, out.String())
}
