package store

import (
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestRedisDrainAfterWriterChange(t *testing.T) {
	addr := os.Getenv("KONTINUE_TEST_REDIS")
	if addr == "" {
		t.Skip("KONTINUE_TEST_REDIS is unset")
	}
	ctx := t.Context()
	catalog, openErr := OpenRedisRuntimeCatalog(addr)
	if openErr != nil {
		t.Fatal(openErr)
	}
	defer catalog.Close()
	id := "lease-" + rand.Text()
	keys := []string{protocol.RouteKey(id), protocol.InflightKey(id), admissionsKey(id), id + "-history"}
	defer catalog.rdb.Del(ctx, keys...)
	route := `{"executionId":1,"slotId":"slot","lifecycleId":"life"}`
	publish := func() {
		t.Helper()
		if err := catalog.rdb.Set(ctx, keys[0], route, time.Minute).Err(); err != nil {
			t.Fatal(err)
		}
	}
	drain := func(writer string, want int) {
		t.Helper()
		got, err := luaDrainRoute.Run(ctx, catalog.rdb, keys, 1, "slot", "life", writer, AdmissionTTL.Milliseconds()).Int()
		if err != nil || got != want {
			t.Fatalf("drain returned %d, want %d: %v", got, want, err)
		}
		exists, err := catalog.rdb.Exists(ctx, keys[0]).Result()
		if err != nil || (exists == 0) != (want == 1) {
			t.Fatalf("route presence after drain: %d %v", exists, err)
		}
	}
	publish()
	drain("former-writer", 0)
	drain("", 0)
	writer, err := luaCurrentWriter.Run(ctx, catalog.rdb, []string{keys[3]}).Text()
	if err != nil {
		t.Fatal(err)
	}
	drain(writer, 1)
	publish()
	now, err := catalog.rdb.Time(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	if err := catalog.rdb.HSet(ctx, keys[3], "since", now.Add(-AdmissionTTL).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	if err := catalog.rdb.Do(ctx, "ZADD", keys[2], now.Add(AdmissionTTL).Unix(), "active").Err(); err != nil {
		t.Fatal(err)
	}
	drain("former-writer", 0)
	if err := catalog.FinishAdmission(ctx, id, "active", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	drain("former-writer", 1)
}
