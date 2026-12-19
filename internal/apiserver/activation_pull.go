package apiserver

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
)

type activationWorker struct {
	node   protocol.NodeHeartbeat
	pull   *protocol.ActivationPull
	cancel context.CancelFunc
}

// Each API replica spreads its outstanding offers over equivalent workers.
// The worker semaphore enforces the node limit across all replicas.
type workerOffers struct {
	mu     sync.Mutex
	active map[string]int
}

func (q *workerOffers) take(nodes []protocol.NodeHeartbeat) (protocol.NodeHeartbeat, []protocol.NodeHeartbeat, func()) {
	q.mu.Lock()
	if q.active == nil {
		q.active = make(map[string]int)
	}
	best := 0
	for i := 1; i < len(nodes); i++ {
		n, b := nodes[i], nodes[best]
		if int64(q.active[n.NodeID])*int64(b.ActivationConcurrency) < int64(q.active[b.NodeID])*int64(n.ActivationConcurrency) {
			best = i
		}
	}
	n := nodes[best]
	q.active[n.NodeID]++
	q.mu.Unlock()
	return n, append(nodes[:best], nodes[best+1:]...), func() {
		q.mu.Lock()
		q.active[n.NodeID]--
		if q.active[n.NodeID] == 0 {
			delete(q.active, n.NodeID)
		}
		q.mu.Unlock()
	}
}

// Start with the preferred worker. While it is occupied, other eligible
// workers can ask for the same unassigned job. Cancel every losing offer
// before making the assignment; no losing worker has received a Carrier.
func (s *Server) requestWorker(ctx context.Context, intent protocol.ActivationOffer, nodes []protocol.NodeHeartbeat) (_ *activationWorker, retErr error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "apiserver.wait_activation_capacity")
	defer func() { telemetry.EndSpan(span, retErr) }()
	type answer struct {
		worker *activationWorker
		err    error
	}
	answers := make(chan answer, len(nodes))
	var offers []*activationWorker
	var winner *activationWorker
	defer func() {
		for _, offer := range offers {
			if offer != winner {
				offer.cancel()
			}
		}
	}()
	remaining := append([]protocol.NodeHeartbeat(nil), nodes...)
	offer := func() {
		n, rest, release := s.activationOffers.take(remaining)
		remaining = rest
		wait, cancel := context.WithCancel(ctx)
		w := &activationWorker{node: n, cancel: sync.OnceFunc(func() { cancel(); release() })}
		offers = append(offers, w)
		go func() {
			client, err := s.nodeClient(wait, n.NodeID, n.GRPCAddr)
			if err == nil {
				w.pull, err = client.OfferActivation(wait, intent)
			}
			answers <- answer{w, err}
		}()
	}
	offer()
	ticker := time.NewTicker(3 * time.Millisecond)
	defer ticker.Stop()
	var lastErr error
	for failed := 0; failed < len(nodes); {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case a := <-answers:
			if a.err == nil {
				winner = a.worker
				return winner, nil
			}
			lastErr = a.err
			failed++
			if len(offers) < len(nodes) {
				offer()
			}
		case <-ticker.C:
			if len(offers) < len(nodes) {
				offer()
			} else {
				ticker.Stop()
			}
		}
	}
	return nil, lastErr
}

// Offer only workers with an idle Carrier. Check again after a worker asks
// for the job: another API can reserve the last Carrier in the meantime.
func (p *PlacementEngine) pullIdleSlot(ctx context.Context, req PlacementRequest, candidates []protocol.NodeHeartbeat, lastGroup bool) (*store.SlotReservation, *activationWorker, error) {
	for len(candidates) > 0 {
		req.unlock()
		ready := candidates[:0]
		for _, node := range candidates {
			count, err := p.catalog.CountIdleSlots(ctx, node.NodeID, req.Tier)
			if err != nil {
				return nil, nil, err
			}
			if count > 0 {
				ready = append(ready, node)
			}
		}
		if len(ready) == 0 {
			// Give already submitted spares one chance before creating
			// dedicated Pods. Retry the normal worker offer and fence.
			if r, ok := p.coldAllocator.(*CarrierPoolReplenisher); ok && lastGroup && req.release != nil && req.Tier == protocol.DefaultCarrierTier && r.cfg.AdaptiveIdleExtra > 0 {
				lastGroup = false
				release, err := r.awaitSpare(ctx, candidates)
				if err != nil {
					return nil, nil, err
				}
				if release != nil {
					defer release()
					continue
				}
			}
			break
		}
		candidates = ready
		selected, err := req.pull(ctx, protocol.ActivationOffer{LifecycleID: req.LifecycleID, SnapshotID: req.SnapshotID, Tier: req.Tier}, candidates)
		if err != nil {
			return nil, nil, err
		}
		// A node may have been cordoned while its offer was pending.
		if p.coldAllocator != nil {
			available, err := p.coldAllocator.NodeAvailable(ctx, selected.node.NodeID)
			if err != nil {
				selected.cancel()
				return nil, nil, err
			}
			if !available {
				selected.cancel()
				candidates = withoutWorker(candidates, selected.node.NodeID)
				continue
			}
		}
		if err := req.fence(ctx); err != nil {
			selected.cancel()
			return nil, nil, err
		}
		var res *store.SlotReservation
		if selected.pull != nil && selected.pull.PreferredSlotID != "" {
			res, err = p.catalog.ReservePreferredIdleSlot(ctx, selected.node.NodeID, req.Tier, req.LifecycleID, selected.pull.PreferredSlotID)
		} else {
			res, err = p.catalog.ReserveIdleSlot(ctx, selected.node.NodeID, req.Tier, req.LifecycleID)
		}
		if err == nil && res.Slot.NodeID == selected.node.NodeID {
			return res, selected, nil
		}
		selected.cancel()
		if err == nil {
			return res, nil, nil
		} // A durable reservation was replayed.
		if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
			return nil, nil, err
		}
		candidates = withoutWorker(candidates, selected.node.NodeID)
	}
	return nil, nil, nil
}

func withoutWorker(nodes []protocol.NodeHeartbeat, id string) []protocol.NodeHeartbeat {
	for i, node := range nodes {
		if node.NodeID == id {
			return append(nodes[:i], nodes[i+1:]...)
		}
	}
	return nodes
}
