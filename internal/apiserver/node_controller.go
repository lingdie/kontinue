package apiserver

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	api "github.com/kontinue-sh/kontinue/pkg/apis/kontinue/v1alpha1"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

// The refill leader refreshes policies on every full sweep. Slot events can
// arrive every 50 ms and reuse that result for at most one poll interval.
// Cache failures too: an unreadable policy must never become a CLI fallback.
// The refill leader owns the cache under refillMu. Workers receive a copy
// with immutable specs so a slow sweep can refresh between nodes.
type poolPolicyCache struct {
	expires time.Time
	specs   []api.SandboxPoolSpec
	failed  bool
}

func (r *CarrierPoolReplenisher) refreshPoolPolicies(ctx context.Context, fullSweep bool) bool {
	if !fullSweep && time.Now().Before(r.policies.expires) {
		return !r.policies.failed
	}
	specs, err := r.poolPolicies(ctx)
	r.policies = poolPolicyCache{
		expires: time.Now().Add(r.cfg.PollInterval), specs: specs, failed: err != nil,
	}
	if err != nil && ctx.Err() == nil {
		slog.Warn("skip Carrier refill", "operation", "list SandboxPools", "error", err)
	}
	return err == nil
}

func (r *CarrierPoolReplenisher) poolPolicies(ctx context.Context) ([]api.SandboxPoolSpec, error) {
	if r.cfg.Pools == nil {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// Use the same resolved namespace as the Pod client. An empty namespace
	// on a dynamic client would list policies across the entire cluster.
	list, err := r.cfg.Pools.Namespace(r.cfg.Namespace).List(ctx, metav1.ListOptions{})
	// RBAC runs before routing. A pre-CRD installation may return 403
	// even when the API version does not exist. Only fall back if discovery
	// confirms absence, never when a policy may be hidden by permissions.
	if apierrors.IsForbidden(err) {
		_, discoveryErr := r.kube.Discovery().RESTClient().Get().AbsPath("/apis", api.GroupVersion.String()).DoRaw(ctx)
		if apierrors.IsNotFound(discoveryErr) {
			return nil, nil
		}
	}
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var policies []api.SandboxPoolSpec
	for _, item := range list.Items {
		if item.GetDeletionTimestamp() != nil {
			continue
		}
		var pool api.SandboxPool
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(item.Object, &pool); err != nil {
			return nil, fmt.Errorf("decode SandboxPool %s: %w", item.GetName(), err)
		}
		policies = append(policies, pool.Spec)
	}
	return policies, nil
}

// Both the full sweep and slot events use the same per-node target. Only
// unmatched workers inherit the CLI buffer. A matching zero is intentional.
func (r *CarrierPoolReplenisher) reconcileNode(ctx context.Context, id string, policies poolPolicyCache) {
	// Bound even in-flight reads and waits for the Pod creation semaphore.
	// A stale target must not authorize a new Pod after the snapshot expires.
	ctx, cancel := context.WithDeadline(ctx, policies.expires)
	defer cancel()

	target := r.TargetIdlePerNode()
	matched := false
	if len(policies.specs) > 0 {
		readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		node, err := r.kube.CoreV1().Nodes().Get(readCtx, id, metav1.GetOptions{})
		cancel()
		if err != nil || !carrierNodeEligible(node) {
			return
		}

		for _, p := range policies.specs {
			if labels.SelectorFromSet(p.NodeSelector).Matches(labels.Set(node.Labels)) && (!matched || int(p.TargetIdlePerNode) > target) {
				target = int(p.TargetIdlePerNode)
				matched = true
			}
		}
	}
	idle, err := r.catalog.CountIdleSlots(ctx, id, protocol.DefaultCarrierTier)
	if err != nil {
		return
	}
	limits := refillLimits{r.cfg.IdleRefillLimit, r.cfg.ActiveRefillLimit}
	if !matched && target > 0 && r.cfg.AdaptiveIdleExtra > 0 {
		if demand, err := r.catalog.PoolDemand(ctx, id); err == nil {
			target, limits = adaptiveRefill(target, idle, demand, r.cfg.AdaptiveIdleExtra, limits)
		}
	}
	r.targets.Store(id, target)
	below := idle < target
	if d, err := r.catalog.ObserveDeficit(ctx, id, below); err == nil && d >= 0 {
		r.refillTime.Observe(d)
	}
	if below && (matched || !r.covered(ctx, id, min(target-idle, limits.idle))) {
		r.createLimitedSpares(ctx, id, protocol.DefaultCarrierTier, target, true, limits)
	}
}

type refillLimits struct{ idle, active int }

// Extra inventory requires sustained demand. Quantize the boost in pairs
// to avoid chasing every claim. A short burst can still unlock throughput
// through the base deficit without inflating the target.
func adaptiveRefill(base, idle int, demand store.DemandWindow, extra int, limits refillLimits) (int, refillLimits) {
	threshold := min(base/2, 10)
	// Trust the whole window when both halves contribute at least
	// a quarter. Cap an isolated spike by evidence in the quieter half.
	sustained := min(demand.Total(), 4*min(demand.Previous, demand.Recent))
	sustained -= sustained % 2
	boost := min(max(0, sustained-threshold), extra, 32)
	deficit := max(0, base-idle)
	// Ramp with drawdown. Recover full capacity by half-empty, including
	// a cold start with no history. A healthy reserve permits a quieter
	// foreground lane even during an isolated burst.
	width := max(1, base/2)
	// Accelerate after a fifth of the reserve has been consumed. A
	// linear ramp alone can fall behind even before the first publication.
	// The reserve in use and the new inventory are separate work.
	// Counting only the larger leaves a growing queue during a ramp.
	pressure := min(width, deficit+boost+max(0, deficit-base/5))
	ramp := func(floor, ceiling int) int {
		floor = min(floor, ceiling)
		return floor + (ceiling-floor)*pressure/width
	}
	return base + boost, refillLimits{idle: ramp(DefaultIdleRefillLimit, limits.idle), active: ramp(DefaultActiveRefillLimit, limits.active)}
}
