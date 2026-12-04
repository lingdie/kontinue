package hydrator

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// Redis owns the idle Carrier set. Only the worker owns a prepared guest.
// Serializing transitions on an individual Carrier keeps unrelated restores independent.
type preparedGuestPool struct {
	service     *Service
	limit       int
	wake        chan struct{}
	foreground  atomic.Int64
	resumeAfter atomic.Int64
	mu          sync.Mutex
	ready       map[string]*preparedGuest
	working     map[string]*preparedJob
	lastError   time.Time
}

type preparedJob struct {
	slot      protocol.CarrierSlot
	done      chan struct{}
	withdrawn bool
}

const preparedBuildLimit = 2

// Leave CPU available for HeldInit's immediate successor, the first guest command.
const preparedRefillDelay = 75 * time.Millisecond

func (p *preparedGuestPool) finishActivation() {
	p.resumeAfter.Store(time.Now().Add(preparedRefillDelay).UnixNano())
	p.foreground.Add(-1)
	p.notify()
}

func newPreparedGuestPool(s *Service, limit int) *preparedGuestPool {
	return &preparedGuestPool{
		service: s, limit: limit, wake: make(chan struct{}, 1),
		ready: make(map[string]*preparedGuest), working: make(map[string]*preparedJob),
	}
}

func (p *preparedGuestPool) notify() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *preparedGuestPool) lookupSlot(id, uid string) (protocol.CarrierSlot, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if g := p.ready[id]; g != nil && !g.retired && g.record.Slot.PodUID == uid {
		return g.record.Slot, true
	}
	if job := p.working[id]; job != nil && !job.withdrawn && job.slot.PodUID == uid {
		return job.slot, true
	}
	return protocol.CarrierSlot{}, false
}

func (p *preparedGuestPool) withdrawn(slot protocol.CarrierSlot) {
	p.mu.Lock()
	if g := p.ready[slot.SlotID]; g != nil && g.record.Slot.PodUID == slot.PodUID {
		g.retired = true
	}
	if job := p.working[slot.SlotID]; job != nil && job.slot.PodUID == slot.PodUID {
		job.withdrawn = true
	}
	p.mu.Unlock()
	p.notify()
}

func (p *preparedGuestPool) offer(snapshot, tier string) (string, func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if snapshot == p.service.cfg.PreparedSnapshotID {
		for id, g := range p.ready {
			if g.offered || g.retired || g.record.Slot.Tier != tier {
				continue
			}
			g.offered = true
			return id, func() { p.mu.Lock(); g.offered = false; p.mu.Unlock() }
		}
	}
	return "", func() {}
}

// hydrateSlot has installed its foreground reservation under Service.mu.
// A concurrent builder can finish for this slot, but another cannot start.
func (p *preparedGuestPool) take(ctx context.Context, id string) (*preparedGuest, error) {
	for {
		p.mu.Lock()
		job := p.working[id]
		if job == nil {
			g := p.ready[id]
			delete(p.ready, id)
			p.mu.Unlock()
			return g, nil
		}
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-job.done:
		}
	}
}

func (p *preparedGuestPool) putBack(g *preparedGuest, retire bool) {
	p.mu.Lock()
	g.retired = g.retired || retire
	p.ready[g.record.Slot.SlotID] = g
	p.mu.Unlock()
	p.notify()
}

func (p *preparedGuestPool) reportError(err error) {
	if err == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if time.Since(p.lastError) > 15*time.Second {
		log.Printf("prepare idle Carriers on %s: %v", p.service.cfg.NodeID, err)
		p.lastError = time.Now()
	}
}

func (s *Service) StartPreparedGuests(ctx context.Context) {
	if s.prepared != nil && s.cfg.CarrierWatcher != nil {
		go s.prepared.run(ctx)
	}
}

func (p *preparedGuestPool) run(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	retry := time.NewTimer(0)
	defer retry.Stop()
	var jobs sync.WaitGroup
	defer jobs.Wait()
	p.notify()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-retry.C:
		case <-p.wake:
		}
		if p.foreground.Load() != 0 {
			continue
		}
		if remaining := time.Until(time.Unix(0, p.resumeAfter.Load())); remaining > 0 {
			retry.Reset(remaining)
			continue
		}
		p.reap(ctx)
		p.mu.Lock()
		count := min(p.limit-len(p.ready)-len(p.working), preparedBuildLimit-len(p.working))
		p.mu.Unlock()
		if count <= 0 {
			continue
		}
		readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		slots, err := p.service.cfg.CarrierWatcher.catalog.ListIdleSlots(readCtx, p.service.cfg.NodeID, protocol.DefaultCarrierTier, p.limit+preparedBuildLimit)
		cancel()
		if err != nil {
			p.reportError(err)
			continue
		}
		for _, slot := range slots {
			if count <= 0 || p.foreground.Load() != 0 || ctx.Err() != nil {
				break
			}
			if slot.NodeID != p.service.cfg.NodeID || slot.Tier != protocol.DefaultCarrierTier || slot.PodUID == "" || slot.NetworkReadyOnly {
				continue
			}
			p.service.mu.Lock()
			p.mu.Lock()
			// The catalog read can overlap an entire foreground activation.
			if p.foreground.Load() != 0 || time.Now().UnixNano() < p.resumeAfter.Load() {
				p.mu.Unlock()
				p.service.mu.Unlock()
				break
			}
			if p.service.activeSlots[slot.SlotID] != nil || p.ready[slot.SlotID] != nil || p.working[slot.SlotID] != nil {
				p.mu.Unlock()
				p.service.mu.Unlock()
				continue
			}
			job := &preparedJob{slot: slot, done: make(chan struct{})}
			p.working[slot.SlotID] = job
			p.mu.Unlock()
			p.service.mu.Unlock()
			count--
			jobs.Go(func() {
				buildCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
				g, err := p.service.buildPreparedGuest(buildCtx, slot)
				cancel()
				p.mu.Lock()
				if g != nil {
					g.retired = g.retired || job.withdrawn
					p.ready[slot.SlotID] = g
				}
				delete(p.working, slot.SlotID)
				close(job.done)
				p.mu.Unlock()
				if err != nil {
					p.reportError(err)
					return
				}
				p.notify()
			})
		}
	}
}

// A failed cleanup retains exclusive ownership and is retried on the next tick.
func (p *preparedGuestPool) reap(ctx context.Context) {
	p.mu.Lock()
	var obsolete []*preparedGuest
	for _, g := range p.ready {
		if g.retired {
			id := g.record.Slot.SlotID
			delete(p.ready, id)
			p.working[id] = &preparedJob{slot: g.record.Slot, done: make(chan struct{}), withdrawn: true}
			obsolete = append(obsolete, g)
		}
	}
	p.mu.Unlock()
	for _, g := range obsolete {
		cleanup, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := p.service.discardPreparedGuest(cleanup, g)
		cancel()
		id := g.record.Slot.SlotID
		p.mu.Lock()
		if err != nil {
			p.ready[id] = g
		}
		job := p.working[id]
		delete(p.working, id)
		close(job.done)
		p.mu.Unlock()
		p.reportError(err)
	}
}
