package store_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/redis/go-redis/v9"
)

func TestRedisPrunesExpiredWorkersAndKeepsRenewedHeartbeats(t *testing.T) {
	addr := os.Getenv("KONTINUE_TEST_REDIS")
	if addr == "" {
		t.Skip("set KONTINUE_TEST_REDIS to a disposable Redis instance")
	}
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	catalog := store.NewRedisRuntimeCatalog(addr, "", 0)
	defer catalog.Close()
	prefix := "heartbeat-" + rand.Text() + "-"
	const count = 270
	ids := make([]any, 0, count)
	keys := make([]string, 0, count)
	pipe := rdb.TxPipeline()
	for i := range count {
		id := fmt.Sprintf("%s%d", prefix, i)
		key := protocol.NodeStatusKey(id)
		ids = append(ids, id)
		keys = append(keys, key)
		raw, _ := json.Marshal(protocol.NodeHeartbeat{NodeID: id, TotalMemBytes: 1000, FreeMemBytes: 400})
		if i%3 != 0 {
			pipe.Set(ctx, key, raw, time.Minute)
		}
	}
	pipe.SAdd(ctx, protocol.RedisPrefixNodeSet, ids...)
	defer func() { rdb.Del(ctx, keys...); rdb.SRem(ctx, protocol.RedisPrefixNodeSet, ids...) }()
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	list, err := catalog.ListHealthyNodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, hb := range list {
		if strings.HasPrefix(hb.NodeID, prefix) {
			found++
		}
	}
	if found != 180 {
		t.Fatalf("found %d of 180 live workers", found)
	}
	live, err := rdb.SMIsMember(ctx, protocol.RedisPrefixNodeSet, ids...).Result()
	if err != nil {
		t.Fatal(err)
	}
	for i, ok := range live {
		if ok != (i%3 != 0) {
			t.Fatalf("wrong membership for worker %d", i)
		}
	}
	id := ids[0].(string)
	if err := catalog.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: id, FreeMemBytes: 300}, time.Minute); err != nil {
		t.Fatal(err)
	}
	list, err = catalog.ListHealthyNodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, hb := range list {
		if hb.NodeID == id && hb.FreeMemBytes == 300 {
			return
		}
	}
	t.Fatal("renewed worker did not rejoin the catalog")
}
