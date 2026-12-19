package apiserver

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestSpareQueueBoundsAndCancellation(t *testing.T) {
	r, _ := newPoolTest(t)
	nodes := []protocol.NodeHeartbeat{{NodeID: "worker"}}
	hint := startHint{ids: []string{"one", "two"}, expires: time.Now().Add(time.Minute)}
	r.starting.Store("worker", hint)
	node, a := r.joinSpare(nodes)
	_, b := r.joinSpare(nodes)
	if _, c := r.joinSpare(nodes); c != nil {
		t.Fatal("more waiters than starts")
	}
	select {
	case <-b:
		t.Fatal("second waiter ran early")
	default:
	}
	r.waiters.leave(node, a)
	select {
	case <-b:
	default:
		t.Fatal("next waiter not notified")
	}
	r.waiters.leave(node, b)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if release, err := r.awaitSpare(ctx, nodes); !errors.Is(err, context.Canceled) || release != nil {
		t.Fatal("lost cancellation", err)
	}
	r.cfg.PollInterval = 10 * time.Millisecond
	if release, err := r.awaitSpare(t.Context(), nodes); err != nil || release != nil || len(r.waiters.byNode) != 0 {
		t.Fatal("failed to fall back", err)
	}
	hint.expires = time.Now().Add(-time.Second)
	r.starting.Store(node, hint)
	if _, ch := r.joinSpare(nodes); ch != nil {
		t.Fatal("joined expired hint")
	}
}

func TestSparePublicationRechecksFence(t *testing.T) {
	r, _ := newPoolTest(t)
	r.cfg.AdaptiveIdleExtra = 8
	r.starting.Store("worker", startHint{ids: []string{"one"}, expires: time.Now().Add(time.Minute)})
	p := NewPlacementEngine(r.catalog, r)
	unlocked := false
	pulled := false
	req := PlacementRequest{Tier: protocol.DefaultCarrierTier, LifecycleID: "life", release: func() { unlocked = true }, beforeClaim: func(context.Context) error { return store.ErrStaleExecutionFence },
		pull: func(_ context.Context, _ protocol.ActivationOffer, nodes []protocol.NodeHeartbeat) (*activationWorker, error) {
			pulled = true
			return &activationWorker{node: nodes[0], cancel: func() {}}, nil
		}}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	go func() {
		for r.waiters.joined.Load() == 0 && ctx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
		if ctx.Err() != nil {
			return
		}
		if err := r.catalog.RegisterIdleSlot(ctx, protocol.CarrierSlot{NodeID: "worker", Tier: req.Tier, SlotID: "one"}); err != nil {
			t.Error(err)
		}
		r.waiters.notify("worker")
	}()
	_, _, err := p.pullIdleSlot(ctx, req, []protocol.NodeHeartbeat{{NodeID: "worker"}}, true)
	if !errors.Is(err, store.ErrStaleExecutionFence) || !unlocked || !pulled {
		t.Fatal(err)
	}
	if n, err := r.catalog.CountIdleSlots(ctx, "worker", req.Tier); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}
