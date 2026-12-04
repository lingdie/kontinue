package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/redis/go-redis/v9"
)

// Lua Script 1: Atomically pop an idle Carrier Slot from kt:pool:idle:{node}:{tier} and return its metadata JSON.
var luaClaimIdleSlot = redis.NewScript(`
if ARGV[2] ~= "" then
    local previous = redis.call("GET", KEYS[2])
    if previous then return previous end
end
while true do
    local slotId = redis.call("SPOP", KEYS[1])
    if not slotId then
        return nil
    end
    local metaKey = ARGV[1] .. slotId
    local meta = redis.call("GET", metaKey)
    if meta then
        redis.call("DEL", metaKey)
        redis.call("SET", "kt:carrier:used:" .. slotId, ARGV[2], "EX", 86400)
        local reservation = cjson.encode({slot=cjson.decode(meta),cold=ARGV[3]=="1"})
        if ARGV[2] ~= "" then redis.call("SET", KEYS[2], reservation) end
        return reservation
    end
end
`)

// Lua Script 2: Monotonic ExecutionID-fenced route upsert (prevents stale starts overwriting newer executions).
var luaPublishRouteFenced = redis.NewScript(`
local state=redis.call("HGET",KEYS[2],"state")
if (state or ARGV[6]~="") and state~="ready" then return 0 end
local cur = redis.call("GET", KEYS[1])
if cur then
    local parsed = cjson.decode(cur)
    local generation = tonumber(parsed.executionId)
    if generation > tonumber(ARGV[1]) or
       (generation == tonumber(ARGV[1]) and ((parsed.slotId or "") ~= ARGV[4] or (parsed.lifecycleId or "") ~= ARGV[5] or (parsed.nodeId or "") ~= ARGV[7])) then
        return 0
    end
end
redis.call("SET", KEYS[1], ARGV[2], "EX", tonumber(ARGV[3]))
return 1
`)

// Lua Script 3: Monotonic ExecutionID-fenced route deletion (prevents delayed teardown deleting a freshly resumed route).
var luaDeleteRouteFenced = redis.NewScript(`
local cur = redis.call("GET", KEYS[1])
if not cur then
    return 1
end
local parsed = cjson.decode(cur)
if tonumber(parsed["executionId"]) ~= tonumber(ARGV[1]) or (parsed["slotId"] or "") ~= ARGV[2] then
    return 0
end
redis.call("DEL", KEYS[1])
return 1
`)

var luaAdmitRoute = redis.NewScript(`
local route = redis.call("GET", KEYS[1])
if not route then return nil end
local owner=cjson.decode(route).ownerKey
if owner and redis.call("HGET",owner,"state")~="ready" then return nil end
local now = tonumber(redis.call("TIME")[1])
redis.call("ZREMRANGEBYSCORE", KEYS[2], "-inf", now)
redis.call("ZADD", KEYS[2], now+tonumber(ARGV[2]), ARGV[1])
redis.call("EXPIRE", KEYS[2], ARGV[2])
return route
`)

var luaDrainRoute = redis.NewScript(`
local raw = redis.call("GET", KEYS[1])
if raw then
    local route = cjson.decode(raw)
	if tonumber(route.executionId) ~= tonumber(ARGV[1]) or route.slotId ~= ARGV[2] or
	   (ARGV[3] ~= "" and (route.lifecycleId or "") ~= ARGV[3]) then return -1 end
end
redis.call("ZREMRANGEBYSCORE", KEYS[3], "-inf", redis.call("TIME")[1])
if redis.call("ZCARD", KEYS[3]) > 0 or tonumber(redis.call("GET", KEYS[2]) or "0") > 0 then return 0 end
redis.call("DEL", KEYS[1])
return 1
`)

// RedisRuntimeCatalog implements RuntimeCatalog over Redis with atomic Lua ExecutionID fencing.
type RedisRuntimeCatalog struct {
	rdb *redis.Client
}

func NewRedisRuntimeCatalog(addr, password string, db int) *RedisRuntimeCatalog {
	return &RedisRuntimeCatalog{
		rdb: redis.NewClient(&redis.Options{
			Addr:                  addr,
			Password:              password,
			ContextTimeoutEnabled: true,
			DB:                    db,
		}),
	}
}

func (c *RedisRuntimeCatalog) Ping(ctx context.Context) error {
	return c.rdb.Ping(ctx).Err()
}

func (c *RedisRuntimeCatalog) Close() error { return c.rdb.Close() }

var luaRegisterIdleSlot = redis.NewScript(`
if redis.call("EXISTS",KEYS[1])==1 then return 0 end
if ARGV[3]~="" and redis.call("GET",KEYS[4])==ARGV[2] and redis.call("EXISTS",KEYS[5])==0 then
    redis.call("DEL",KEYS[2],KEYS[4])
    redis.call("SREM",KEYS[3],ARGV[2])
    redis.call("SET",KEYS[1],ARGV[3],"EX",86400)
    redis.call("SET",KEYS[5],cjson.encode({slot=cjson.decode(ARGV[1]),cold=true}))
    return 1
end
if ARGV[4]=="1" then return 0 end
redis.call("SET",KEYS[2],ARGV[1],"EX",86400)
redis.call("SADD",KEYS[3],ARGV[2])
return 1
`)

func (c *RedisRuntimeCatalog) RegisterIdleSlot(ctx context.Context, slot protocol.CarrierSlot) error {
	_, err := c.RegisterColdCarrier(ctx, slot, "")
	return err
}

func (c *RedisRuntimeCatalog) ExpectColdCarrier(ctx context.Context, life, slotID string, ttl time.Duration) error {
	return c.rdb.Set(ctx, "kt:cold:expected:"+life, slotID, ttl).Err()
}

func (c *RedisRuntimeCatalog) ExpectedColdCarrier(ctx context.Context, life string) (string, error) {
	slot, err := c.rdb.Get(ctx, "kt:cold:expected:"+life).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	return slot, err
}

func (c *RedisRuntimeCatalog) RegisterColdCarrier(ctx context.Context, slot protocol.CarrierSlot, life string) (bool, error) {
	if slot.Tier == "" {
		slot.Tier = protocol.DefaultCarrierTier
	}
	raw, err := json.Marshal(slot)
	if err != nil {
		return false, err
	}
	result, err := luaRegisterIdleSlot.Run(ctx, c.rdb, []string{"kt:carrier:used:" + slot.SlotID, protocol.CarrierMetaKey(slot.SlotID),
		protocol.IdlePoolKey(slot.NodeID, slot.Tier), "kt:cold:expected:" + life, "kt:placement:" + life}, raw, slot.SlotID, life, slot.NetworkReadyOnly).Int()
	return result == 1, err
}

var luaRemoveIdleSlot = redis.NewScript(`
local meta=redis.call("GET",KEYS[2])
if meta then
    local slot=cjson.decode(meta)
    if slot.nodeId==ARGV[2] and slot.tier==ARGV[3] then
        if (slot.podUid or "")~=ARGV[4] or (slot.podSandboxId or "")~=ARGV[5] then return 0 end
        redis.call("DEL",KEYS[2])
    end
end
return redis.call("SREM",KEYS[1],ARGV[1])
`)

func (c *RedisRuntimeCatalog) RemoveIdleSlot(ctx context.Context, slot protocol.CarrierSlot) error {
	if slot.Tier == "" {
		slot.Tier = protocol.DefaultCarrierTier
	}
	return luaRemoveIdleSlot.Run(ctx, c.rdb, []string{protocol.IdlePoolKey(slot.NodeID, slot.Tier), protocol.CarrierMetaKey(slot.SlotID)},
		slot.SlotID, slot.NodeID, slot.Tier, slot.PodUID, slot.PodSandboxID).Err()
}

func (c *RedisRuntimeCatalog) ClaimIdleSlot(ctx context.Context, nodeID, tier string) (*protocol.CarrierSlot, error) {
	r, err := c.ReserveIdleSlot(ctx, nodeID, tier, "", false)
	if err != nil {
		return nil, err
	}
	return &r.Slot, nil
}

// LookupReservation replays an existing assignment without consuming new capacity.
func (c *RedisRuntimeCatalog) LookupReservation(ctx context.Context, life string) (*SlotReservation, error) {
	if life == "" {
		return nil, nil
	}
	raw, err := c.rdb.Get(ctx, "kt:placement:"+life).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var reservation SlotReservation
	if err := json.Unmarshal(raw, &reservation); err != nil {
		return nil, err
	}
	return &reservation, nil
}

func (c *RedisRuntimeCatalog) ReserveIdleSlot(ctx context.Context, nodeID, tier, life string, cold bool) (*SlotReservation, error) {
	if tier == "" {
		tier = protocol.DefaultCarrierTier
	}
	raw, err := luaClaimIdleSlot.Run(ctx, c.rdb, []string{protocol.IdlePoolKey(nodeID, tier), "kt:placement:" + life}, protocol.RedisPrefixCarrierMeta, life, cold).Text()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNoIdleCarrierSlot
	}
	if err != nil {
		return nil, err
	}
	var r SlotReservation
	if err := json.Unmarshal([]byte(raw), &r); err != nil {
		return nil, err
	}
	return &r, nil
}

var luaFinishReservation = redis.NewScript(`
redis.call("DEL",KEYS[2])
local raw=redis.call("GET",KEYS[1])
if not raw then return 1 end
if ARGV[2]=="1" then
    local slot=cjson.decode(raw).slot
    local used="kt:carrier:used:"..slot.slotId
    if redis.call("GET",used)==ARGV[1] then
        redis.call("DEL",used)
        if not slot.networkReadyOnly then
            redis.call("SET",ARGV[3]..slot.slotId,cjson.encode(slot),"EX",86400)
            redis.call("SADD",ARGV[4]..slot.nodeId..":"..slot.tier,slot.slotId)
        end
    end
end
redis.call("DEL",KEYS[1])
return 1
`)

func (c *RedisRuntimeCatalog) FinishReservation(ctx context.Context, life string, returnUnused bool) error {
	return luaFinishReservation.Run(ctx, c.rdb, []string{"kt:placement:" + life, "kt:cold:expected:" + life}, life, returnUnused, protocol.RedisPrefixCarrierMeta, protocol.RedisPrefixIdlePool).Err()
}

func (c *RedisRuntimeCatalog) CountIdleSlots(ctx context.Context, nodeID, tier string) (int, error) {
	if tier == "" {
		tier = protocol.DefaultCarrierTier
	}
	n, err := c.rdb.SCard(ctx, protocol.IdlePoolKey(nodeID, tier)).Result()
	return int(n), err
}

func (c *RedisRuntimeCatalog) PublishRoute(ctx context.Context, route protocol.RouteRecord) error {
	raw, err := json.Marshal(route)
	if err != nil {
		return err
	}
	res, err := luaPublishRouteFenced.Run(ctx, c.rdb, []string{protocol.RouteKey(route.SandboxID), OwnerKey(route)},
		route.ExecutionID, string(raw), int((24 * time.Hour).Seconds()), route.SlotID, route.LifecycleID, route.OwnerKey, route.NodeID).Int()
	if err != nil {
		return err
	}
	if res == 0 {
		return ErrStaleExecutionFence
	}
	return nil
}

func (c *RedisRuntimeCatalog) GetRoute(ctx context.Context, sandboxID string) (*protocol.RouteRecord, error) {
	raw, err := c.rdb.Get(ctx, protocol.RouteKey(sandboxID)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var rec protocol.RouteRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, err
	}
	return &rec, nil
}

func (c *RedisRuntimeCatalog) DeleteRouteFenced(ctx context.Context, sandboxID string, executionID int64, slotID string) error {
	res, err := luaDeleteRouteFenced.Run(ctx, c.rdb, []string{protocol.RouteKey(sandboxID)}, executionID, slotID).Int()
	if err != nil {
		return err
	}
	if res == 0 {
		return ErrStaleExecutionFence
	}
	return nil
}

func (c *RedisRuntimeCatalog) AdmitRoute(ctx context.Context, id, requestID string) (*protocol.RouteRecord, error) {
	raw, err := luaAdmitRoute.Run(ctx, c.rdb, []string{protocol.RouteKey(id), admissionsKey(id)}, requestID, int(AdmissionTTL.Seconds())).Text()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var r protocol.RouteRecord
	if err = json.Unmarshal([]byte(raw), &r); err != nil {
		_ = c.FinishAdmission(context.WithoutCancel(ctx), id, requestID)
		return nil, err
	}
	return &r, nil
}

func admissionsKey(id string) string { return "kt:admissions:" + id }

var luaRenewAdmission = redis.NewScript(`
local now = tonumber(redis.call("TIME")[1])
local route=redis.call("GET",KEYS[2])
if not route then return 0 end
local owner=cjson.decode(route).ownerKey
if owner and redis.call("HGET",owner,"state")~="ready" then return 0 end
local expires = redis.call("ZSCORE", KEYS[1], ARGV[1])
if not expires or tonumber(expires) <= now then return 0 end
redis.call("ZADD", KEYS[1], now+tonumber(ARGV[2]), ARGV[1])
redis.call("EXPIRE", KEYS[1], ARGV[2])
return 1
`)

func (c *RedisRuntimeCatalog) RenewAdmission(ctx context.Context, id, requestID string) error {
	n, err := luaRenewAdmission.Run(ctx, c.rdb, []string{admissionsKey(id), protocol.RouteKey(id)}, requestID, int(AdmissionTTL.Seconds())).Int()
	if err == nil && n == 0 {
		return ErrNotFound
	}
	return err
}
func (c *RedisRuntimeCatalog) FinishAdmission(ctx context.Context, id, requestID string) error {
	return c.rdb.ZRem(ctx, admissionsKey(id), requestID).Err()
}

func (c *RedisRuntimeCatalog) DrainRoute(ctx context.Context, r protocol.RouteRecord) error {
	result, err := luaDrainRoute.Run(ctx, c.rdb, []string{protocol.RouteKey(r.SandboxID), protocol.InflightKey(r.SandboxID), admissionsKey(r.SandboxID)}, r.ExecutionID, r.SlotID, r.LifecycleID).Int()
	if err != nil {
		return err
	}
	switch result {
	case -1:
		return ErrStaleExecutionFence
	case 0:
		return ErrTransitionLocked
	}
	return nil
}

func (c *RedisRuntimeCatalog) TouchSandboxActive(ctx context.Context, sandboxID string, at time.Time) error {
	return c.rdb.Set(ctx, protocol.ActiveAtKey(sandboxID), strconv.FormatInt(at.UnixNano(), 10), 24*time.Hour).Err()
}

var luaAdjustInflight = redis.NewScript(`
local count = redis.call("INCRBY", KEYS[1], ARGV[1])
if count <= 0 then redis.call("DEL", KEYS[1]); return 0 end
return count
`)

func (c *RedisRuntimeCatalog) AdjustInflight(ctx context.Context, id string, delta int64) (int64, error) {
	return luaAdjustInflight.Run(ctx, c.rdb, []string{protocol.InflightKey(id)}, delta).Int64()
}

var luaCountInflight = redis.NewScript(`
redis.call("ZREMRANGEBYSCORE", KEYS[2], "-inf", redis.call("TIME")[1])
return tonumber(redis.call("GET", KEYS[1]) or "0") + redis.call("ZCARD", KEYS[2])
`)

func (c *RedisRuntimeCatalog) Inflight(ctx context.Context, sandboxID string) (int64, error) {
	return luaCountInflight.Run(ctx, c.rdb, []string{protocol.InflightKey(sandboxID), admissionsKey(sandboxID)}).Int64()
}

func (c *RedisRuntimeCatalog) GetLastActive(ctx context.Context, sandboxID string) (time.Time, bool, error) {
	val, err := c.rdb.Get(ctx, protocol.ActiveAtKey(sandboxID)).Result()
	if errors.Is(err, redis.Nil) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	ns, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return time.Time{}, false, err
	}
	return time.Unix(0, ns).UTC(), true, nil
}

func (c *RedisRuntimeCatalog) UpsertNodeHeartbeat(ctx context.Context, hb protocol.NodeHeartbeat, ttl time.Duration) error {
	hb.UpdatedAt = time.Now().UTC()
	raw, err := json.Marshal(hb)
	if err != nil {
		return err
	}
	pipe := c.rdb.TxPipeline()
	pipe.Set(ctx, protocol.NodeStatusKey(hb.NodeID), raw, ttl)
	pipe.SAdd(ctx, protocol.RedisPrefixNodeSet, hb.NodeID)
	_, err = pipe.Exec(ctx)
	return err
}

// Read and prune each batch atomically with UpsertNodeHeartbeat's transaction.
// A fresh heartbeat cannot arrive between checking expiry and removing membership.
var luaListNodeBatch = redis.NewScript(`
local values = redis.call("MGET", unpack(KEYS, 2))
local live, expired = {}, {}
for i, value in ipairs(values) do
    if value then
        live[#live+1] = value
    else
        expired[#expired+1] = ARGV[i]
    end
end
if #expired > 0 then redis.call("SREM", KEYS[1], unpack(expired)) end
return live
`)

func (c *RedisRuntimeCatalog) GetNodeHeartbeat(ctx context.Context, node string) (*protocol.NodeHeartbeat, error) {
	raw, err := c.rdb.Get(ctx, protocol.NodeStatusKey(node)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var hb protocol.NodeHeartbeat
	if err := json.Unmarshal(raw, &hb); err != nil {
		return nil, err
	}
	if hb.NodeID != node {
		return nil, fmt.Errorf("worker heartbeat identity mismatch")
	}
	return &hb, nil
}

func (c *RedisRuntimeCatalog) ListHealthyNodes(ctx context.Context) ([]protocol.NodeHeartbeat, error) {
	ids, err := c.rdb.SMembers(ctx, protocol.RedisPrefixNodeSet).Result()
	if err != nil {
		return nil, err
	}
	var out []protocol.NodeHeartbeat
	for batch := range slices.Chunk(ids, 256) {
		keys := make([]string, 1, len(batch)+1)
		keys[0] = protocol.RedisPrefixNodeSet
		args := make([]any, 0, len(batch))
		for _, id := range batch {
			keys = append(keys, protocol.NodeStatusKey(id))
			args = append(args, id)
		}
		raw, err := luaListNodeBatch.Run(ctx, c.rdb, keys, args...).StringSlice()
		if err != nil {
			return nil, err
		}
		for _, value := range raw {
			var hb protocol.NodeHeartbeat
			if json.Unmarshal([]byte(value), &hb) == nil {
				out = append(out, hb)
			}
		}
	}
	return out, nil
}

type idempotencyEnvelope struct {
	Status int    `json:"status"`
	Body   []byte `json:"body"`
}

func (c *RedisRuntimeCatalog) SaveIdempotency(ctx context.Context, key string, statusCode int, body []byte, ttl time.Duration) error {
	raw, _ := json.Marshal(idempotencyEnvelope{Status: statusCode, Body: body})
	return c.rdb.Set(ctx, protocol.RedisPrefixIdempotency+key, raw, ttl).Err()
}

func (c *RedisRuntimeCatalog) GetIdempotency(ctx context.Context, key string) (int, []byte, bool, error) {
	raw, err := c.rdb.Get(ctx, protocol.RedisPrefixIdempotency+key).Bytes()
	if errors.Is(err, redis.Nil) {
		return 0, nil, false, nil
	}
	if err != nil {
		return 0, nil, false, err
	}
	var env idempotencyEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return 0, nil, false, err
	}
	return env.Status, env.Body, true, nil
}
