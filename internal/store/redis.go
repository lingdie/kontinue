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

// A promoted replica can still advertise a Carrier claimed on the fenced
// primary. Only CRI discovery on this writer may refill the idle pool.
const luaWriterPool = luaWriterID + `
local function openPool(pool, writer)
    local key = "kt:pool-writer:" .. pool
    if redis.call("GET", key) ~= writer then
        redis.call("DEL", pool)
        redis.call("SET", key, writer)
    end
end
local function reservation(key, writer)
    local raw = redis.call("GET", key)
    if raw and cjson.decode(raw).writer == writer then return raw end
    if raw then redis.call("DEL", key) end
    return nil
end
`

// Check pressure in the claim transaction. A heartbeat can change while
// the API is waiting for a worker offer or permission to create a cold Pod.
const luaArenaPressure = `
local function arenaPressure(key)
    local hb = redis.call("GET",key)
    return hb and cjson.decode(hb).arenaPressure
end
`

// A cold intent can subsequently win a warm alternative. Count that
// lifecycle once without extending its window on replay. Optional demand
// telemetry must never invalidate a committed reservation.
const luaPoolDemand = `
local function recordDemand(node,life,slot)
    local key="kt:pool:demand:"..node
    local now=redis.pcall("TIME")
    if now[1] then
        local id=life~="" and "life:"..life or "slot:"..slot
        redis.pcall("ZADD",key,"NX",now[1],id)
        redis.pcall("ZREMRANGEBYRANK",key,0,-65)
        redis.pcall("EXPIRE",key,10)
    end
end
`

var luaClaimIdleSlot = redis.NewScript(luaWriterPool + luaArenaPressure + luaPoolDemand + `
local writer = writerID()
if ARGV[2] ~= "" then
    local previous = reservation(KEYS[2], writer)
    if previous then return previous end
end
if arenaPressure(KEYS[4]) then return nil end
if redis.call("GET", "kt:pool-writer:" .. KEYS[1]) ~= writer then return nil end
local allocation="` + AllocationWarm + `"
if ARGV[3]~="" then
    if redis.call("HGET",KEYS[3],"slot")~=ARGV[3] or
       redis.call("HGET",KEYS[3],"node")~=ARGV[5] or
       redis.call("HGET",KEYS[3],"tier")~=ARGV[6] then return nil end
    allocation="` + AllocationAlternative + `"
end
local preferred=ARGV[4]
while true do
    local slotId
    if preferred ~= "" and redis.call("SREM",KEYS[1],preferred)==1 then
        slotId=preferred
    else
        slotId=redis.call("SPOP",KEYS[1])
    end
    preferred=""
    if not slotId then
        return nil
    end
    local metaKey = ARGV[1] .. slotId
    local meta = redis.call("GET", metaKey)
    if meta then
        local slot=cjson.decode(meta)
        if slot.slotId~=slotId or slot.nodeId~=ARGV[5] or slot.tier~=ARGV[6] or slot.networkReadyOnly or
           redis.call("EXISTS","kt:carrier:used:"..slotId)==1 then
            return nil
        end
        redis.call("DEL", metaKey)
        redis.call("SET", "kt:carrier:used:" .. slotId, ARGV[2], "EX", 86400)
        if ARGV[3]~="" then redis.call("HDEL",KEYS[3],"slot") end
        local reservation = cjson.encode({slot=slot,allocation=allocation,writer=writer})
        if ARGV[2] ~= "" then redis.call("SET", KEYS[2], reservation) end
        if ARGV[7]=="1" then recordDemand(slot.nodeId,ARGV[2],slotId) end
        -- A denied notification must not interrupt or invalidate the claim.
        redis.pcall("PUBLISH","` + poolEvents + `",slot.nodeId)
        return reservation
    end
end
`)

// Lua Script 2: Monotonic ExecutionID-fenced route upsert (prevents stale starts overwriting newer executions).
var luaPublishRouteFenced = redis.NewScript(luaOwnerReady + `
if not ownerReady(KEYS[2]) then return 0 end
local cur = redis.call("GET", KEYS[1])
if cur then
    local parsed = cjson.decode(cur)
    local generation = tonumber(parsed.executionId)
    if generation > tonumber(ARGV[1]) or
       (generation == tonumber(ARGV[1]) and ((parsed.slotId or "") ~= ARGV[4] or (parsed.lifecycleId or "") ~= ARGV[5] or (parsed.nodeId or "") ~= ARGV[6])) then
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

var luaAdmitRoute = redis.NewScript(luaOwnerReady + `
local route = redis.call("GET", KEYS[1])
if not route then return nil end
local owner=cjson.decode(route).ownerKey
if not ownerReady(owner) then return nil end
local now = tonumber(redis.call("TIME")[1])
redis.call("ZREMRANGEBYSCORE", KEYS[2], "-inf", now)
redis.call("ZADD", KEYS[2], now+tonumber(ARGV[2]), ARGV[1])
redis.call("EXPIRE", KEYS[2], ARGV[2])
return route
`)

var luaDrainRoute = redis.NewScript(luaAdmissionHistory + `
local raw = redis.call("GET", KEYS[1])
if raw then
    local route = cjson.decode(raw)
	if tonumber(route.executionId) ~= tonumber(ARGV[1]) or route.slotId ~= ARGV[2] or
	   (ARGV[3] ~= "" and (route.lifecycleId or "") ~= ARGV[3]) then return -1 end
end
local writer = writerID()
if writer ~= ARGV[4] then
    local since = observeWriter(KEYS[4], writer)
    if milliseconds() - since < tonumber(ARGV[5]) then return 0 end
end
redis.call("ZREMRANGEBYSCORE", KEYS[3], "-inf", redis.call("TIME")[1])
if redis.call("ZCARD", KEYS[3]) > 0 or tonumber(redis.call("GET", KEYS[2]) or "0") > 0 then return 0 end
redis.call("DEL", KEYS[1])
return 1
`)

// RedisRuntimeCatalog implements RuntimeCatalog over Redis with atomic Lua ExecutionID fencing.
type RedisRuntimeCatalog struct {
	rdb         *redis.Client
	trackDemand bool
}

func (c *RedisRuntimeCatalog) Ping(ctx context.Context) error {
	pipe := c.rdb.Pipeline()
	pipe.Eval(ctx, luaWriterID+"return writerID()", nil)
	// XX exercises write admission (including ACLs and replication limits)
	// without creating the reserved probe key or growing the replication log.
	pipe.SetXX(ctx, "kt:readiness:writer", "1", time.Minute)
	_, err := pipe.Exec(ctx)
	return err
}

func (c *RedisRuntimeCatalog) Close() error { return c.rdb.Close() }

// Prefetch advice expires independently of snapshots and never authorizes a restore.
func (c *RedisRuntimeCatalog) WritePageHints(ctx context.Context, digest string, data []byte) error {
	return c.rdb.Set(ctx, "kt:prefetch:"+digest, data, 7*24*time.Hour).Err()
}

func (c *RedisRuntimeCatalog) ReadPageHints(ctx context.Context, digest string) ([]byte, error) {
	return c.rdb.GetRange(ctx, "kt:prefetch:"+digest, 0, 64*1024).Bytes()
}

var luaRegisterIdleSlot = redis.NewScript(luaWriterPool + `
local writer = writerID()
if writer ~= ARGV[5] then return 0 end
openPool(KEYS[3], writer)
if redis.call("EXISTS",KEYS[1])==1 then return 0 end
local slot=cjson.decode(ARGV[1])
if ARGV[3]~="" and redis.call("HGET",KEYS[4],"slot")==ARGV[2]
    and redis.call("HGET",KEYS[4],"node")==slot.nodeId and redis.call("HGET",KEYS[4],"tier")==slot.tier
    and not reservation(KEYS[5],writer) then
    redis.call("DEL",KEYS[2])
    redis.call("HDEL",KEYS[4],"slot")
    redis.call("SREM",KEYS[3],ARGV[2])
    redis.call("SET",KEYS[1],ARGV[3],"EX",86400)
    redis.call("SET",KEYS[5],cjson.encode({slot=slot,allocation="` + AllocationDedicated + `",writer=writer}))
    return 1
end
if ARGV[4]=="1" then return 0 end
redis.call("SET",KEYS[2],ARGV[1],"EX",86400)
if redis.call("SADD",KEYS[3],ARGV[2])==1 then
    redis.pcall("PUBLISH","` + poolEvents + `",slot.nodeId)
end
return 1
`)

func (c *RedisRuntimeCatalog) RegisterIdleSlot(ctx context.Context, slot protocol.CarrierSlot) error {
	writer, err := c.WriterID(ctx)
	if err != nil {
		return err
	}
	_, err = c.RegisterColdCarrier(ctx, slot, "", writer)
	return err
}

// Keep the node visible to all refill leaders from before Pod creation
// through the durable placement handoff. Only the slot field is consumed
// by discovery. Redis time bounds abandoned intents even after API failure.
var luaExpectCold = redis.NewScript(luaArenaPressure + luaPoolDemand + `
if arenaPressure(KEYS[3]) then return 0 end
local old=redis.call("HGET",KEYS[1],"node")
if old then redis.call("ZREM","kt:cold:node:"..old,ARGV[1]) end
local now=redis.call("TIME")
local deadline=now[1]*1000+math.floor(now[2]/1000)+tonumber(ARGV[5])
redis.call("HSET",KEYS[1],"slot",ARGV[4],"node",ARGV[2],"tier",ARGV[3])
redis.call("PEXPIRE",KEYS[1],ARGV[5])
redis.call("ZADD",KEYS[2],deadline,ARGV[1])
if redis.call("PTTL",KEYS[2])<tonumber(ARGV[5]) then redis.call("PEXPIRE",KEYS[2],ARGV[5]) end
if ARGV[6]=="1" then recordDemand(ARGV[2],ARGV[1],ARGV[4]) end
return 1
`)

func (c *RedisRuntimeCatalog) ExpectColdCarrier(ctx context.Context, life, node, tier, slotID string, ttl time.Duration) error {
	ok, err := luaExpectCold.Run(ctx, c.rdb, []string{"kt:cold:intent:" + life, "kt:cold:node:" + node, protocol.NodeStatusKey(node)}, life, node, tier, slotID, ttl.Milliseconds(), c.trackDemand && tier == protocol.DefaultCarrierTier).Int()
	if err == nil && ok == 0 {
		return ErrNoIdleCarrierSlot
	}
	return err
}

var luaColdRequests = redis.NewScript(`
local now=redis.call("TIME")
redis.call("ZREMRANGEBYSCORE",KEYS[1],"-inf",now[1]*1000+math.floor(now[2]/1000))
return redis.call("ZCARD",KEYS[1])
`)

func (c *RedisRuntimeCatalog) ColdRequests(ctx context.Context, node string) (int, error) {
	return luaColdRequests.Run(ctx, c.rdb, []string{"kt:cold:node:" + node}).Int()
}

func (c *RedisRuntimeCatalog) ExpectedColdCarrier(ctx context.Context, life string) (string, error) {
	slot, err := c.rdb.HGet(ctx, "kt:cold:intent:"+life, "slot").Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	return slot, err
}

func (c *RedisRuntimeCatalog) RegisterColdCarrier(ctx context.Context, slot protocol.CarrierSlot, life, writer string) (bool, error) {
	if slot.Tier == "" {
		slot.Tier = protocol.DefaultCarrierTier
	}
	raw, err := json.Marshal(slot)
	if err != nil {
		return false, err
	}
	result, err := luaRegisterIdleSlot.Run(ctx, c.rdb, []string{"kt:carrier:used:" + slot.SlotID, protocol.CarrierMetaKey(slot.SlotID),
		protocol.IdlePoolKey(slot.NodeID, slot.Tier), "kt:cold:intent:" + life, "kt:placement:" + life}, raw, slot.SlotID, life, slot.NetworkReadyOnly, writer).Int()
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
	r, err := c.ReserveIdleSlot(ctx, nodeID, tier, "")
	if err != nil {
		return nil, err
	}
	return &r.Slot, nil
}

var luaLookupReservation = redis.NewScript(luaWriterPool + `return reservation(KEYS[1], writerID())`)

// LookupReservation replays an existing assignment without consuming new capacity.
func (c *RedisRuntimeCatalog) LookupReservation(ctx context.Context, life string) (*SlotReservation, error) {
	if life == "" {
		return nil, nil
	}
	raw, err := luaLookupReservation.Run(ctx, c.rdb, []string{"kt:placement:" + life}).Text()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var reservation SlotReservation
	if err := json.Unmarshal([]byte(raw), &reservation); err != nil {
		return nil, err
	}
	return &reservation, nil
}

func (c *RedisRuntimeCatalog) ReservePreferredIdleSlot(ctx context.Context, nodeID, tier, life, preferredID string) (*SlotReservation, error) {
	return c.reserveIdleSlot(ctx, nodeID, tier, life, "", preferredID)
}
func (c *RedisRuntimeCatalog) ReserveIdleSlot(ctx context.Context, nodeID, tier, life string) (*SlotReservation, error) {
	return c.reserveIdleSlot(ctx, nodeID, tier, life, "", "")
}

// ReserveColdAlternative must never turn cancellation or a replaced intent
// into a new allocation. An existing winner is always replayed.
func (c *RedisRuntimeCatalog) ReserveColdAlternative(ctx context.Context, node, tier, life, expected string) (*SlotReservation, error) {
	if life == "" || expected == "" {
		return nil, ErrNoIdleCarrierSlot
	}
	return c.reserveIdleSlot(ctx, node, tier, life, expected, "")
}

func (c *RedisRuntimeCatalog) reserveIdleSlot(ctx context.Context, nodeID, tier, life, expected, preferredID string) (*SlotReservation, error) {
	if tier == "" {
		tier = protocol.DefaultCarrierTier
	}
	track := "0"
	if c.trackDemand && tier == protocol.DefaultCarrierTier {
		track = "1"
	}
	raw, err := luaClaimIdleSlot.Run(ctx, c.rdb, []string{protocol.IdlePoolKey(nodeID, tier), "kt:placement:" + life, "kt:cold:intent:" + life, protocol.NodeStatusKey(nodeID)}, protocol.RedisPrefixCarrierMeta, life, expected, preferredID, nodeID, tier, track).Text()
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

var luaFinishReservation = redis.NewScript(luaWriterPool + `
local node=redis.call("HGET",KEYS[2],"node")
if node then redis.call("ZREM","kt:cold:node:"..node,ARGV[1]) end
redis.call("DEL",KEYS[2])
local raw=redis.call("GET",KEYS[1])
if not raw then return 1 end
if ARGV[2]=="1" then
    local record=cjson.decode(raw)
    local slot=record.slot
    local used="kt:carrier:used:"..slot.slotId
    local writer=writerID()
    if record.writer==writer and redis.call("GET",used)==ARGV[1] then
        redis.call("DEL",used)
        if not slot.networkReadyOnly then
            openPool(ARGV[4]..slot.nodeId..":"..slot.tier, writer)
            redis.call("SET",ARGV[3]..slot.slotId,cjson.encode(slot),"EX",86400)
            redis.call("SADD",ARGV[4]..slot.nodeId..":"..slot.tier,slot.slotId)
        end
    end
end
redis.call("DEL",KEYS[1])
return 1
`)

func (c *RedisRuntimeCatalog) FinishReservation(ctx context.Context, life string, returnUnused bool) error {
	return luaFinishReservation.Run(ctx, c.rdb, []string{"kt:placement:" + life, "kt:cold:intent:" + life}, life, returnUnused, protocol.RedisPrefixCarrierMeta, protocol.RedisPrefixIdlePool).Err()
}

var luaCountIdleSlots = redis.NewScript(luaWriterID + `
if redis.call("GET", "kt:pool-writer:" .. KEYS[1]) ~= writerID() then return 0 end
return redis.call("SCARD", KEYS[1])
`)

func (c *RedisRuntimeCatalog) CountIdleSlots(ctx context.Context, nodeID, tier string) (int, error) {
	if tier == "" {
		tier = protocol.DefaultCarrierTier
	}
	return luaCountIdleSlots.Run(ctx, c.rdb, []string{protocol.IdlePoolKey(nodeID, tier)}).Int()
}

func (c *RedisRuntimeCatalog) PublishRoute(ctx context.Context, route protocol.RouteRecord) error {
	route.OwnerKey = OwnerKey(route)
	raw, err := json.Marshal(route)
	if err != nil {
		return err
	}
	res, err := luaPublishRouteFenced.Run(ctx, c.rdb, []string{protocol.RouteKey(route.SandboxID), route.OwnerKey},
		route.ExecutionID, string(raw), int((24 * time.Hour).Seconds()), route.SlotID, route.LifecycleID, route.NodeID).Int()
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
		_ = c.FinishAdmission(context.WithoutCancel(ctx), id, requestID, time.Time{})
		return nil, err
	}
	return &r, nil
}

func admissionsKey(id string) string { return "kt:admissions:" + id }

var luaRenewAdmission = redis.NewScript(luaOwnerReady + `
local now = tonumber(redis.call("TIME")[1])
local route=redis.call("GET",KEYS[2])
if not route then return 0 end
local owner=cjson.decode(route).ownerKey
if not ownerReady(owner) then return 0 end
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
func (c *RedisRuntimeCatalog) FinishAdmission(ctx context.Context, id, requestID string, activeAt time.Time) error {
	// Send activity and release in order in one round trip. Rejected
	// requests must never extend the idle lifetime.
	if activeAt.IsZero() {
		return c.rdb.ZRem(ctx, admissionsKey(id), requestID).Err()
	}
	pipe := c.rdb.Pipeline()
	pipe.Set(ctx, protocol.ActiveAtKey(id), strconv.FormatInt(activeAt.UnixNano(), 10), 24*time.Hour)
	pipe.ZRem(ctx, admissionsKey(id), requestID)
	_, err := pipe.Exec(ctx)
	return err
}

func (c *RedisRuntimeCatalog) DrainRoute(ctx context.Context, r protocol.RouteRecord, placementWriter string) error {
	result, err := luaDrainRoute.Run(ctx, c.rdb, []string{protocol.RouteKey(r.SandboxID), protocol.InflightKey(r.SandboxID), admissionsKey(r.SandboxID), admissionHistoryKey},
		r.ExecutionID, r.SlotID, r.LifecycleID, placementWriter, AdmissionTTL.Milliseconds()).Int()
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

var luaReadIdleSlots = redis.NewScript(luaWriterPool + `
if redis.call("GET","kt:pool-writer:"..KEYS[1])~=writerID() then return {} end
local result={}
for _,id in ipairs(redis.call("SRANDMEMBER",KEYS[1],ARGV[2])) do
  local meta=redis.call("GET",ARGV[1]..id)
  if meta then table.insert(result,meta) end
end
return result`)

func (c *RedisRuntimeCatalog) ListIdleSlots(ctx context.Context, nodeID, tier string, limit int) ([]protocol.CarrierSlot, error) {
	if limit <= 0 {
		return nil, nil
	}
	raw, err := luaReadIdleSlots.Run(ctx, c.rdb, []string{protocol.IdlePoolKey(nodeID, tier)}, protocol.RedisPrefixCarrierMeta, limit).StringSlice()
	if err != nil {
		return nil, err
	}
	slots := make([]protocol.CarrierSlot, 0, len(raw))
	for _, row := range raw {
		var slot protocol.CarrierSlot
		if err := json.Unmarshal([]byte(row), &slot); err != nil {
			return nil, err
		}
		slots = append(slots, slot)
	}
	return slots, nil
}
