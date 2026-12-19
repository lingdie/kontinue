package store

import (
	"context"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/redis/go-redis/v9"
)

// Notifications are hints. Reconciliation reads the current writer's state
// again and periodically repairs missed events after disconnect or failover.
const poolEvents = "kt:pool:changed"

func (c *RedisRuntimeCatalog) WatchPool(ctx context.Context, notify func(string)) {
	sub := c.rdb.Subscribe(ctx, poolEvents)
	defer sub.Close()
	messages := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-messages:
			if !ok {
				return
			}
			notify(msg.Payload)
		}
	}
}

func (c *MemoryRuntimeCatalog) WatchPool(ctx context.Context, notify func(string)) {
	for {
		select {
		case <-ctx.Done():
			return
		case node := <-c.poolEvents:
			notify(node)
		}
	}
}

func (c *MemoryRuntimeCatalog) poolChanged(node string) {
	select {
	case c.poolEvents <- node:
	default:
	}
}

// A slot can be claimed before Kubernetes reports Ready. Both publication
// and ownership prove that it no longer consumes a startup permit.
func (c *RedisRuntimeCatalog) PublishedSlots(ctx context.Context, ids []string) (map[string]bool, error) {
	pipe := c.rdb.Pipeline()
	cmds := make(map[string]*redis.IntCmd, len(ids))
	for _, id := range ids {
		cmds[id] = pipe.Exists(ctx, protocol.RedisPrefixCarrierMeta+id, "kt:carrier:used:"+id)
	}
	if len(ids) > 0 {
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, err
		}
	}
	done := make(map[string]bool, len(ids))
	for id, cmd := range cmds {
		done[id] = cmd.Val() > 0
	}
	return done, nil
}

func (c *MemoryRuntimeCatalog) PublishedSlots(_ context.Context, ids []string) (map[string]bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	done := make(map[string]bool, len(ids))
	for _, id := range ids {
		_, done[id] = c.usedSlots[id]
	}
	for _, slots := range c.idlePools {
		for _, slot := range slots {
			if _, ok := done[slot.SlotID]; ok {
				done[slot.SlotID] = true
			}
		}
	}
	return done, nil
}

// The refill leader can change on every sweep. Keep the start time on the
// shared writer and report each completed deficit interval only once.
var observeDeficit = redis.NewScript(`
local t=redis.call("TIME")
local now=t[1]*1000+math.floor(t[2]/1000)
if ARGV[1]=="1" then
    redis.call("SET",KEYS[1],now,"NX","EX",86400)
    return -1
end
local start=redis.call("GET",KEYS[1])
if not start then return -1 end
redis.call("DEL",KEYS[1])
return now-tonumber(start)
`)

func (c *RedisRuntimeCatalog) ObserveDeficit(ctx context.Context, node string, below bool) (time.Duration, error) {
	ms, err := observeDeficit.Run(ctx, c.rdb, []string{"kt:pool:deficit:" + node}, below).Int64()
	return time.Duration(ms) * time.Millisecond, err
}

func (c *MemoryRuntimeCatalog) ObserveDeficit(_ context.Context, node string, below bool) (time.Duration, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	start, ok := c.deficits[node]
	if below {
		if !ok {
			c.deficits[node] = time.Now()
		}
		return -1, nil
	}
	if !ok {
		return -1, nil
	}
	delete(c.deficits, node)
	return time.Since(start), nil
}

// EnablePoolDemand must be called before serving requests.
func (c *RedisRuntimeCatalog) EnablePoolDemand()  { c.trackDemand = true }
func (c *MemoryRuntimeCatalog) EnablePoolDemand() { c.demand = make(map[string][]poolClaim) }

// DemandWindow splits ten writer-clock seconds into two equal intervals.
type DemandWindow struct{ Previous, Recent int }

func (w DemandWindow) Total() int { return w.Previous + w.Recent }

var recentClaims = redis.NewScript(`
local now=tonumber(redis.call("TIME")[1])
return {redis.call("ZCOUNT",KEYS[1],now-9,now-5),redis.call("ZCOUNT",KEYS[1],now-4,"+inf")}
`)

func (c *RedisRuntimeCatalog) PoolDemand(ctx context.Context, node string) (DemandWindow, error) {
	counts, err := recentClaims.Run(ctx, c.rdb, []string{"kt:pool:demand:" + node}).Int64Slice()
	if err != nil {
		return DemandWindow{}, err
	}
	return DemandWindow{Previous: int(counts[0]), Recent: int(counts[1])}, nil
}
func (c *MemoryRuntimeCatalog) PoolDemand(_ context.Context, node string) (DemandWindow, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now().Unix()
	var w DemandWindow
	for _, t := range c.demand[node] {
		switch age := now - t.at.Unix(); {
		case age < 5:
			w.Recent++
		case age < 10:
			w.Previous++
		}
	}
	return w, nil
}

type poolClaim struct {
	id string
	at time.Time
}

// Called under c.mu for both a dedicated intent and an idle reservation.
func (c *MemoryRuntimeCatalog) recordDemand(node, tier, life, slot string) {
	if c.demand == nil || tier != protocol.DefaultCarrierTier {
		return
	}
	id := "life:" + life
	if life == "" {
		id = "slot:" + slot
	}
	now := time.Now()
	history := c.demand[node]
	for _, item := range history {
		if item.id == id && now.Sub(item.at) < 10*time.Second {
			return
		}
	}
	history = append(history, poolClaim{id, now})
	c.demand[node] = history[max(0, len(history)-64):]
}
