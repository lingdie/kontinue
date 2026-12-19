package apiserver

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// A queue grants a turn to look for idle capacity, never a reservation.
// Only the head probes the catalog. A lost hint costs at most one probe
// interval. No lifecycle lock or create permit is held while waiting.
type spareWaiters struct {
	mu            sync.Mutex
	byNode        map[string][]chan struct{}
	joined, ready atomic.Uint64
}

func (q *spareWaiters) notify(node string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.wake(node)
}
func (q *spareWaiters) wake(node string) {
	if list := q.byNode[node]; len(list) > 0 {
		select {
		case list[0] <- struct{}{}:
		default:
		}
	}
}

func (q *spareWaiters) leave(node string, ch chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	list := q.byNode[node]
	i := slices.Index(list, ch)
	list = slices.Delete(list, i, i+1)
	if len(list) == 0 {
		delete(q.byNode, node)
		return
	}
	q.byNode[node] = list
	if i == 0 {
		q.wake(node)
	}
}

func (r *CarrierPoolReplenisher) joinSpare(nodes []protocol.NodeHeartbeat) (string, chan struct{}) {
	q := &r.waiters
	q.mu.Lock()
	defer q.mu.Unlock()
	pick := ""
	free := 0
	for _, n := range nodes {
		raw, ok := r.starting.Load(n.NodeID)
		if !ok {
			continue
		}
		hint := raw.(startHint)
		if !time.Now().Before(hint.expires) {
			continue
		}
		if room := len(hint.ids) - len(q.byNode[n.NodeID]); room > free {
			pick = n.NodeID
			free = room
		}
	}
	if free == 0 {
		return "", nil
	}
	if q.byNode == nil {
		q.byNode = make(map[string][]chan struct{})
	}
	ch := make(chan struct{}, 1)
	q.byNode[pick] = append(q.byNode[pick], ch)
	q.joined.Add(1)
	if len(q.byNode[pick]) == 1 {
		q.wake(pick)
	}
	return pick, ch
}

func (r *CarrierPoolReplenisher) awaitSpare(ctx context.Context, nodes []protocol.NodeHeartbeat) (release func(), err error) {
	node, ch := r.joinSpare(nodes)
	if ch == nil {
		return nil, nil
	}
	leave := func() { r.waiters.leave(node, ch) }
	defer func() {
		if release == nil {
			leave()
		}
	}()
	probeCtx, cancel := context.WithTimeout(ctx, min(2*time.Second, r.cfg.PollInterval))
	defer cancel()
	var probe <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-probeCtx.Done():
			return nil, ctx.Err()
		case <-ch:
		case <-probe:
		}
		n, err := r.catalog.CountIdleSlots(probeCtx, node, protocol.DefaultCarrierTier)
		if probeCtx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil {
			return nil, err
		}
		if n > 0 {
			r.waiters.ready.Add(1)
			return leave, nil
		}
		probe = time.After(150 * time.Millisecond)
	}
}
