package store

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// MemoryRuntimeCatalog implements RuntimeCatalog with identical atomic fencing semantics to Redis Lua scripts.
type MemoryRuntimeCatalog struct {
	poolEvents   chan string
	demand       map[string][]poolClaim
	deficits     map[string]time.Time
	usedSlots    map[string]string
	reservations map[string]SlotReservation
	expectedCold map[string]coldCarrierExpectation
	reports      map[string]timedReport
	mu           sync.Mutex
	idlePools    map[string][]protocol.CarrierSlot
	routes       map[string]protocol.RouteRecord
	activeAt     map[string]time.Time
	inflight     map[string]int64
	admissions   map[string]map[string]time.Time
	nodes        map[string]nodeEntry
	idempotency  map[string]idempEntry
}

type nodeEntry struct {
	hb      protocol.NodeHeartbeat
	expires time.Time
}

type coldCarrierExpectation struct {
	node, tier string
	slotID     string
	expires    time.Time
}

type idempEntry struct {
	status  int
	body    []byte
	expires time.Time
}

func (*MemoryRuntimeCatalog) Close() error { return nil }

func (*MemoryRuntimeCatalog) Ping(ctx context.Context) error { return ctx.Err() }

const memoryWriter = "memory"

func (*MemoryRuntimeCatalog) WriterID(ctx context.Context) (string, error) {
	return memoryWriter, ctx.Err()
}

func NewMemoryRuntimeCatalog() *MemoryRuntimeCatalog {
	return &MemoryRuntimeCatalog{
		deficits:     make(map[string]time.Time),
		poolEvents:   make(chan string, 256),
		reservations: make(map[string]SlotReservation),
		expectedCold: make(map[string]coldCarrierExpectation),
		usedSlots:    make(map[string]string),
		reports:      make(map[string]timedReport),
		idlePools:    make(map[string][]protocol.CarrierSlot),
		routes:       make(map[string]protocol.RouteRecord),
		activeAt:     make(map[string]time.Time),
		inflight:     make(map[string]int64),
		admissions:   make(map[string]map[string]time.Time),
		nodes:        make(map[string]nodeEntry),
		idempotency:  make(map[string]idempEntry),
	}
}

func (c *MemoryRuntimeCatalog) RegisterIdleSlot(ctx context.Context, slot protocol.CarrierSlot) error {
	_, err := c.RegisterColdCarrier(ctx, slot, "", memoryWriter)
	return err
}

func (c *MemoryRuntimeCatalog) ExpectColdCarrier(_ context.Context, life, node, tier, slotID string, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if entry := c.nodes[node]; entry.hb.ArenaPressure && now.Before(entry.expires) {
		return ErrNoIdleCarrierSlot
	}
	for key, expected := range c.expectedCold {
		if !now.Before(expected.expires) {
			delete(c.expectedCold, key)
		}
	}
	c.recordDemand(node, tier, life, slotID)
	c.expectedCold[life] = coldCarrierExpectation{node: node, tier: tier, slotID: slotID, expires: now.Add(ttl)}
	return nil
}

func (c *MemoryRuntimeCatalog) ColdRequests(_ context.Context, node string) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	n := 0
	for _, v := range c.expectedCold {
		if v.node == node && now.Before(v.expires) {
			n++
		}
	}
	return n, nil
}

func (c *MemoryRuntimeCatalog) ExpectedColdCarrier(_ context.Context, life string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	expected := c.expectedCold[life]
	if time.Now().Before(expected.expires) {
		return expected.slotID, nil
	}
	return "", nil
}

func (c *MemoryRuntimeCatalog) RegisterColdCarrier(_ context.Context, slot protocol.CarrierSlot, life, writer string) (bool, error) {
	if writer != memoryWriter {
		return false, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if slot.Tier == "" {
		slot.Tier = protocol.DefaultCarrierTier
	}
	k := protocol.IdlePoolKey(slot.NodeID, slot.Tier)
	if _, used := c.usedSlots[slot.SlotID]; used {
		return false, nil
	}
	expected := c.expectedCold[life]
	if _, reserved := c.reservations[life]; life != "" && expected.slotID == slot.SlotID && expected.node == slot.NodeID && expected.tier == slot.Tier && time.Now().Before(expected.expires) && !reserved {
		c.usedSlots[slot.SlotID] = life
		c.reservations[life] = SlotReservation{Slot: slot, Allocation: AllocationDedicated, Writer: memoryWriter}
		expected.slotID = ""
		c.expectedCold[life] = expected
		for i, idle := range c.idlePools[k] {
			if idle.SlotID == slot.SlotID {
				c.idlePools[k] = slices.Delete(c.idlePools[k], i, i+1)
				break
			}
		}
		return true, nil
	}
	if slot.NetworkReadyOnly {
		return false, nil
	}
	for i, prior := range c.idlePools[k] {
		if prior.SlotID == slot.SlotID {
			c.idlePools[k][i] = slot
			return true, nil
		}
	}
	c.idlePools[k] = append(c.idlePools[k], slot)
	c.poolChanged(slot.NodeID)
	return true, nil
}

func (c *MemoryRuntimeCatalog) RemoveIdleSlot(_ context.Context, slot protocol.CarrierSlot) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if slot.Tier == "" {
		slot.Tier = protocol.DefaultCarrierTier
	}
	k := protocol.IdlePoolKey(slot.NodeID, slot.Tier)
	list := c.idlePools[k]
	filtered := list[:0]
	for _, s := range list {
		if s.SlotID != slot.SlotID || s.PodUID != slot.PodUID || s.PodSandboxID != slot.PodSandboxID {
			filtered = append(filtered, s)
		}
	}
	c.idlePools[k] = filtered
	return nil
}

func (c *MemoryRuntimeCatalog) ClaimIdleSlot(ctx context.Context, nodeID, tier string) (*protocol.CarrierSlot, error) {
	r, err := c.ReserveIdleSlot(ctx, nodeID, tier, "")
	if err != nil {
		return nil, err
	}
	return &r.Slot, nil
}

func (c *MemoryRuntimeCatalog) FinishReservation(_ context.Context, life string, returnUnused bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.expectedCold, life)
	r, ok := c.reservations[life]
	if ok && returnUnused && c.usedSlots[r.Slot.SlotID] == life {
		delete(c.usedSlots, r.Slot.SlotID)
		if !r.Slot.NetworkReadyOnly {
			k := protocol.IdlePoolKey(r.Slot.NodeID, r.Slot.Tier)
			c.idlePools[k] = append(c.idlePools[k], r.Slot)
		}
	}
	delete(c.reservations, life)
	return nil
}

func (c *MemoryRuntimeCatalog) LookupReservation(_ context.Context, life string) (*SlotReservation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.reservations[life]
	if !ok {
		return nil, nil
	}
	return &r, nil
}

func (c *MemoryRuntimeCatalog) ReservePreferredIdleSlot(ctx context.Context, nodeID, tier, life, preferredID string) (*SlotReservation, error) {
	return c.reserveIdleSlot(ctx, nodeID, tier, life, "", preferredID)
}
func (c *MemoryRuntimeCatalog) ReserveIdleSlot(ctx context.Context, nodeID, tier, life string) (*SlotReservation, error) {
	return c.reserveIdleSlot(ctx, nodeID, tier, life, "", "")
}

// ReserveColdAlternative must never turn cancellation or a replaced intent
// into a new allocation. An existing winner is always replayed.
func (c *MemoryRuntimeCatalog) ReserveColdAlternative(ctx context.Context, node, tier, life, expected string) (*SlotReservation, error) {
	if life == "" || expected == "" {
		return nil, ErrNoIdleCarrierSlot
	}
	return c.reserveIdleSlot(ctx, node, tier, life, expected, "")
}

func (c *MemoryRuntimeCatalog) reserveIdleSlot(ctx context.Context, nodeID, tier, life, expected, preferredID string) (*SlotReservation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r, ok := c.reservations[life]; ok {
		return &r, nil
	}
	if tier == "" {
		tier = protocol.DefaultCarrierTier
	}
	k := protocol.IdlePoolKey(nodeID, tier)
	if entry := c.nodes[nodeID]; entry.hb.ArenaPressure && time.Now().Before(entry.expires) {
		return nil, ErrNoIdleCarrierSlot
	}
	intent := c.expectedCold[life]
	if expected != "" && (intent.slotID != expected || intent.node != nodeID || intent.tier != tier || !time.Now().Before(intent.expires)) {
		return nil, ErrNoIdleCarrierSlot
	}
	list := c.idlePools[k]
	if len(list) == 0 {
		return nil, ErrNoIdleCarrierSlot
	}
	last := len(list) - 1
	if preferredID != "" {
		for i := range list {
			if list[i].SlotID == preferredID {
				list[i], list[last] = list[last], list[i]
				break
			}
		}
	}
	slot := list[last]
	c.idlePools[k] = list[:last]
	c.recordDemand(nodeID, tier, life, slot.SlotID)
	c.poolChanged(slot.NodeID)
	c.usedSlots[slot.SlotID] = life
	allocation := AllocationWarm
	if expected != "" {
		intent.slotID = ""
		c.expectedCold[life] = intent
		allocation = AllocationAlternative
	}
	r := SlotReservation{Slot: slot, Allocation: allocation, Writer: memoryWriter}
	if life != "" {
		c.reservations[life] = r
	}
	return &r, nil
}

func (c *MemoryRuntimeCatalog) CountIdleSlots(_ context.Context, nodeID, tier string) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if tier == "" {
		tier = protocol.DefaultCarrierTier
	}
	return len(c.idlePools[protocol.IdlePoolKey(nodeID, tier)]), nil
}

func (c *MemoryRuntimeCatalog) UpsertNodeHeartbeat(_ context.Context, hb protocol.NodeHeartbeat, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	hb.UpdatedAt = time.Now().UTC()
	c.nodes[hb.NodeID] = nodeEntry{hb: hb, expires: time.Now().Add(ttl)}
	return nil
}

func (c *MemoryRuntimeCatalog) GetNodeHeartbeat(_ context.Context, node string) (*protocol.NodeHeartbeat, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.nodes[node]
	if !ok || !time.Now().Before(e.expires) {
		delete(c.nodes, node)
		return nil, ErrNotFound
	}
	return &e.hb, nil
}

func (c *MemoryRuntimeCatalog) ListHealthyNodes(_ context.Context) ([]protocol.NodeHeartbeat, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	var out []protocol.NodeHeartbeat
	for id, e := range c.nodes {
		if now.After(e.expires) {
			delete(c.nodes, id)
			continue
		}
		out = append(out, e.hb)
	}
	return out, nil
}

func (c *MemoryRuntimeCatalog) SaveIdempotency(_ context.Context, key string, statusCode int, body []byte, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.idempotency[key] = idempEntry{status: statusCode, body: append([]byte(nil), body...), expires: time.Now().Add(ttl)}
	return nil
}

func (c *MemoryRuntimeCatalog) GetIdempotency(_ context.Context, key string) (int, []byte, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.idempotency[key]
	if !ok || time.Now().After(e.expires) {
		delete(c.idempotency, key)
		return 0, nil, false, nil
	}
	return e.status, append([]byte(nil), e.body...), true, nil
}

func (c *MemoryRuntimeCatalog) ListIdleSlots(_ context.Context, nodeID, tier string, limit int) ([]protocol.CarrierSlot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pool := c.idlePools[protocol.IdlePoolKey(nodeID, tier)]
	if limit <= 0 {
		return nil, nil
	}
	return slices.Clone(pool[:min(len(pool), limit)]), nil
}
