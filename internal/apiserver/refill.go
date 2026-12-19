package apiserver

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (r *CarrierPoolReplenisher) Start(ctx context.Context) {
	if r == nil || r.kube == nil {
		return
	}
	// Coalesce bursts per node. A bounded queue keeps Redis delivery independent
	// of Kubernetes latency. The full sweep covers dropped or contended hints.
	changed := make(chan string, 1024)
	go r.catalog.WatchPool(ctx, func(node string) {
		if r.cfg.AdaptiveIdleExtra > 0 {
			r.waiters.notify(node)
		}
		select {
		case changed <- node:
		default:
		}
	})
	go func() {
		sweep := time.NewTicker(r.cfg.PollInterval)
		defer sweep.Stop()
		flush := time.NewTicker(50 * time.Millisecond)
		defer flush.Stop()
		pending := map[string]bool{}
		quiet := make(map[string]time.Time)
		for {
			select {
			case <-ctx.Done():
				return
			case node := <-changed:
				// Let an isolated foreground activation run before starting its
				// replacement. A second hint immediately releases the batch.
				if r.cfg.AdaptiveIdleExtra > 0 && !pending[node] && quiet[node].IsZero() && !r.refillBusy(node) {
					quiet[node] = time.Now().Add(200 * time.Millisecond)
				} else {
					delete(quiet, node)
					pending[node] = true
				}
			case <-sweep.C:
				r.reconcilePoolWatermarks(ctx)
			case now := <-flush.C:
				for node, until := range quiet {
					if !now.Before(until) {
						pending[node] = true
						delete(quiet, node)
					}
				}
				if len(pending) > 0 {
					r.reconcilePoolChanges(ctx, pending)
				}
			}
		}
	}()
}

func (r *CarrierPoolReplenisher) reconcilePoolChanges(ctx context.Context, pending map[string]bool) {
	release, ok := r.tryRefill(ctx)
	if !ok {
		return
	}
	defer release()
	if !r.refreshPoolPolicies(ctx, false) {
		// The next full sweep covers any dropped hints.
		clear(pending)
		return
	}
	// Keep one leader and policy snapshot for the whole batch. A slow
	// node should not serialize independent workers behind its Pod creates.
	var scans errgroup.Group
	scans.SetLimit(16)
	for node := range pending {
		if !time.Now().Before(r.policies.expires) {
			break
		}
		scans.Go(func() error {
			if hb, err := r.catalog.GetNodeHeartbeat(ctx, node); err == nil && !hb.ArenaPressure {
				r.reconcileNode(ctx, node, r.policies)
			}
			return nil
		})
	}
	_ = scans.Wait()
	// Replay the batch if interrupted. poolState recounts admitted Pods.
	if time.Now().Before(r.policies.expires) {
		clear(pending)
	}
}

func (r *CarrierPoolReplenisher) reconcilePoolWatermarks(ctx context.Context) {
	release, ok := r.tryRefill(ctx)
	if !ok {
		return
	}
	defer release()
	r.starting.Clear()
	if !r.refreshPoolPolicies(ctx, true) {
		return
	}
	nodes, err := r.catalog.ListHealthyNodes(ctx)
	if err != nil {
		return
	}
	var wg sync.WaitGroup
	nodeScans := make(chan struct{}, 16)
	for _, n := range nodes {
		if n.ArenaPressure {
			continue
		}
		nodeScans <- struct{}{}
		// Waiting for a worker can outlast the current policy snapshot.
		if !r.refreshPoolPolicies(ctx, false) {
			<-nodeScans
			break
		}
		policies := r.policies
		wg.Go(func() {
			defer func() { <-nodeScans }()
			r.reconcileNode(ctx, n.NodeID, policies)
		})
	}
	wg.Wait()
}

// A single writer admits speculative Pods, including extras for cold requests.
// A new leader reconstructs the in-flight count from Kubernetes.
func (r *CarrierPoolReplenisher) tryRefill(ctx context.Context) (func(), bool) {
	if !r.refillMu.TryLock() {
		return nil, false
	}
	if r.cfg.Leader == nil {
		return r.refillMu.Unlock, true
	}
	release, ok, err := r.cfg.Leader.TryLeader(ctx, protocol.LeaderReplenisher)
	if err != nil || !ok {
		r.refillMu.Unlock()
		return nil, false
	}
	return func() {
		release()
		r.refillMu.Unlock()
	}, true
}

type carrierPoolState struct {
	idle, starting, matching, requests int
	dedicated                          bool
	pending                            []string
}

func (r *CarrierPoolReplenisher) poolState(ctx context.Context, node, tier string) (state carrierPoolState, err error) {
	pods, err := r.kube.CoreV1().Pods(r.cfg.Namespace).List(ctx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + node,
		LabelSelector: protocol.LabelRole + "=" + protocol.RoleCarrierPod,
	})
	if err != nil {
		return state, err
	}
	var ids []string
	tiers := map[string]string{}
	dedicated := map[string]bool{}
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		// Long-running occupied Pods can outlive the catalog ownership TTL.
		// Give discovery a sweep after Ready before trusting Kubernetes alone.
		settled := false
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue && time.Since(condition.LastTransitionTime.Time) >= r.cfg.PollInterval {
				settled = true
				break
			}
		}
		if settled {
			continue
		}
		id := "slot-" + pod.Name
		ids = append(ids, id)
		tiers[id] = pod.Labels[protocol.LabelCarrierTier]
		dedicated[id] = pod.Labels[protocol.LabelColdLifecycle] != ""
	}
	published, err := r.catalog.PublishedSlots(ctx, ids)
	if err != nil {
		return state, err
	}
	// Read idle after publication so a slot moving from starting to idle
	// cannot be omitted from both counts.
	state.idle, err = r.catalog.CountIdleSlots(ctx, node, tier)
	if err != nil {
		return state, err
	}
	state.requests, err = r.catalog.ColdRequests(ctx, node)
	if err != nil {
		return state, err
	}
	for _, id := range ids {
		if published[id] {
			continue
		}
		if dedicated[id] {
			state.dedicated = true
			continue
		}
		state.starting++
		if tiers[id] == tier {
			state.matching++
			state.pending = append(state.pending, id)
		}
	}
	return state, nil
}

func (r *CarrierPoolReplenisher) createSpares(ctx context.Context, node, tier string, count int, watermarks bool) {
	r.createLimitedSpares(ctx, node, tier, count, watermarks, refillLimits{r.cfg.IdleRefillLimit, r.cfg.ActiveRefillLimit})
}

func (r *CarrierPoolReplenisher) createLimitedSpares(ctx context.Context, node, tier string, count int, watermarks bool, limits refillLimits) {
	state, err := r.poolState(ctx, node, tier)
	if err != nil {
		return
	}
	if watermarks {
		// The caller supplied the absolute policy target. Recount after
		// listing Pods so publication cannot leave a slot out of both totals.
		count -= state.idle + state.matching
	}
	foreground := state.requests > 0 || state.dedicated
	limit := limits.idle
	if !foreground && r.cfg.Leader != nil {
		foreground, err = r.cfg.Leader.NodeActivating(ctx, node)
		if err != nil {
			return
		}
	}
	if foreground {
		limit = min(limit, limits.active)
	}
	adaptive := watermarks && r.cfg.AdaptiveIdleExtra > 0 && tier == protocol.DefaultCarrierTier
	if adaptive && state.requests > 0 {
		// Cold intents already provision capacity. Preserve a recovery lane
		// even when all dedicated starts stall or are reassigned.
		limit = min(limit, max(1, limits.active-state.requests))
	}
	var mu sync.Mutex
	var creates errgroup.Group
	for range min(count, limit-state.starting) {
		creates.Go(func() error {
			pod, _, err := r.createDirectBoundPod(ctx, node, tier, "")
			if adaptive && err == nil {
				mu.Lock()
				state.pending = append(state.pending, "slot-"+pod.Name)
				mu.Unlock()
			}
			return err
		})
	}
	if err := creates.Wait(); err != nil && ctx.Err() == nil {
		slog.Warn("create spare Carrier", "node_id", node, "error", err)
	}
	if adaptive {
		r.starting.Store(node, startHint{ids: state.pending, expires: r.policies.expires})
	}
}

type startHint struct {
	ids     []string
	expires time.Time
}

// A publication during an active refill is not an isolated request.
// This hint changes batching latency only. Admission still recounts Pods.
func (r *CarrierPoolReplenisher) refillBusy(node string) bool {
	raw, ok := r.starting.Load(node)
	if !ok {
		return false
	}
	h := raw.(startHint)
	return len(h.ids) > DefaultIdleRefillLimit && time.Now().Before(h.expires)
}

// Local hints can only suppress a scan. Every admission still requires a
// fresh Pod list. Full sweeps discard hints even for deleted or failed Pods.
func (r *CarrierPoolReplenisher) covered(ctx context.Context, node string, need int) bool {
	raw, ok := r.starting.Load(node)
	if !ok {
		return false
	}
	hint := raw.(startHint)
	if !time.Now().Before(hint.expires) {
		return false
	}
	ids := hint.ids
	if len(ids) < need {
		return false
	}
	done, err := r.catalog.PublishedSlots(ctx, ids)
	if err != nil {
		return false
	}
	for _, id := range ids {
		if !done[id] {
			need--
		}
	}
	return need <= 0
}
