package store

import (
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestDemandExpires(t *testing.T) {
	c := NewMemoryRuntimeCatalog()
	c.EnablePoolDemand()
	now := time.Now()
	c.demand["node"] = []poolClaim{{"one", now.Add(-11 * time.Second)}, {"two", now}}
	if n, _ := c.PoolDemand(t.Context(), "node"); n.Total() != 1 {
		t.Fatalf("recent claims %+v", n)
	}
	c.demand["node"][1].at = now.Add(-7 * time.Second)
	if w, _ := c.PoolDemand(t.Context(), "node"); w.Previous != 1 || w.Recent != 0 {
		t.Fatal(w)
	}
	c.demand["node"][1].at = now.Add(-12 * time.Second)
	if n, _ := c.PoolDemand(t.Context(), "node"); n.Total() != 0 {
		t.Fatalf("expired claims %+v", n)
	}
}

func TestColdDemandDeduplicated(t *testing.T) {
	c := NewMemoryRuntimeCatalog()
	c.EnablePoolDemand()
	for _, tier := range []string{"default", "default", "other"} {
		if err := c.ExpectColdCarrier(t.Context(), "life", "node", tier, "slot", time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	if n, _ := c.PoolDemand(t.Context(), "node"); n.Total() != 1 {
		t.Fatal(n)
	}
}

func TestSharedDemandAcrossRedisReplicas(t *testing.T) {
	endpoint := os.Getenv("KONTINUE_TEST_REDIS")
	if endpoint == "" {
		t.Skip("provide disposable Redis")
	}
	open := func() *RedisRuntimeCatalog {
		c, err := OpenRedisRuntimeCatalog(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		c.EnablePoolDemand()
		t.Cleanup(func() { c.Close() })
		return c
	}
	writer, reader := open(), open()
	ctx := t.Context()
	node, life, id := rand.Text(), rand.Text(), rand.Text()
	if err := writer.ExpectColdCarrier(ctx, life, node, "default", "dedicated", time.Minute); err != nil {
		t.Fatal(err)
	}
	if n, err := reader.PoolDemand(ctx, node); err != nil || n.Total() != 1 {
		t.Fatal(n, err)
	}
	if err := writer.RegisterIdleSlot(ctx, protocol.CarrierSlot{SlotID: id, NodeID: node, Tier: "default"}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.ReserveColdAlternative(ctx, node, "default", life, "dedicated"); err != nil {
		t.Fatal(err)
	}
	if n, err := reader.PoolDemand(ctx, node); err != nil || n.Total() != 1 {
		t.Fatal(n, err)
	}
	for range 70 {
		if err := writer.ExpectColdCarrier(ctx, rand.Text(), node, "default", rand.Text(), time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := reader.PoolDemand(ctx, node); err != nil || n.Total() != 64 {
		t.Fatal(n, err)
	}
}
