package store_test

import (
	"context"
	"crypto/rand"
	"os"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestPreparedCarrierHintRemainsScopedAndReplayable(t *testing.T) {
	check := func(t *testing.T, c store.RuntimeCatalog) {
		ctx := context.Background()
		node := "prepared-test-" + rand.Text()
		slot := func(host string) protocol.CarrierSlot {
			return protocol.CarrierSlot{NodeID: host, Tier: "default", SlotID: "slot-" + rand.Text(), PodUID: rand.Text()}
		}
		a, b, other := slot(node), slot(node), slot(node+"-other")
		for _, s := range []protocol.CarrierSlot{a, b, other} {
			if err := c.RegisterIdleSlot(ctx, s); err != nil {
				t.Fatal(err)
			}
			defer c.RemoveIdleSlot(ctx, s)
		}
		choices, err := c.ListIdleSlots(ctx, node, a.Tier, 8)
		if err != nil || len(choices) != 2 {
			t.Fatal(choices, err)
		}
		for _, s := range choices {
			if s.NodeID != node {
				t.Fatal("read another node's capacity")
			}
		}
		life1, life2 := rand.Text(), rand.Text()
		first, err := c.ReservePreferredIdleSlot(ctx, node, a.Tier, life1, a.SlotID)
		if err != nil || first.Slot != a {
			t.Fatal(first, err)
		}
		defer c.FinishReservation(ctx, life1, false)
		replay, err := c.ReservePreferredIdleSlot(ctx, other.NodeID, other.Tier, life1, other.SlotID)
		if err != nil || *replay != *first {
			t.Fatal(replay, err)
		}
		fallback, err := c.ReservePreferredIdleSlot(ctx, node, b.Tier, life2, other.SlotID)
		if err != nil || fallback.Slot != b {
			t.Fatal(fallback, err)
		}
		defer c.FinishReservation(ctx, life2, false)
		if n, err := c.CountIdleSlots(ctx, other.NodeID, other.Tier); err != nil || n != 1 {
			t.Fatal(n, err)
		}
	}
	t.Run("memory", func(t *testing.T) { check(t, store.NewMemoryRuntimeCatalog()) })
	t.Run("redis", func(t *testing.T) {
		addr := os.Getenv("KONTINUE_TEST_REDIS")
		if addr == "" {
			t.Skip("Redis endpoint not provided")
		}
		c := store.NewRedisRuntimeCatalog(addr, "", 0)
		defer c.Close()
		check(t, c)
	})
}
