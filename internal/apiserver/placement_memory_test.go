package apiserver

import (
	"context"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestPlacementRanksMeasuredHeadroomAheadOfUnknownCapacity(t *testing.T) {
	ctx := context.Background()
	catalog := store.NewMemoryRuntimeCatalog()
	for _, hb := range []protocol.NodeHeartbeat{
		{NodeID: "unknown"},
		{NodeID: "malformed", TotalMemBytes: 100, FreeMemBytes: 200},
		{NodeID: "busy", TotalMemBytes: 1000, FreeMemBytes: 50},
		{NodeID: "available", TotalMemBytes: 1000, FreeMemBytes: 250},
	} {
		if err := catalog.UpsertNodeHeartbeat(ctx, hb, time.Minute); err != nil {
			t.Fatal(err)
		}
		if err := catalog.RegisterIdleSlot(ctx, protocol.CarrierSlot{SlotID: "slot-" + hb.NodeID, NodeID: hb.NodeID, Tier: protocol.DefaultCarrierTier}); err != nil {
			t.Fatal(err)
		}
	}
	placement := NewPlacementEngine(catalog, nil)
	for _, want := range []string{"available", "busy"} {
		pick, err := placement.SelectAndClaimSlot(ctx, PlacementRequest{LifecycleID: "life-" + want})
		if err != nil || pick.Node.NodeID != want {
			t.Fatalf("want %s: got %v, %v", want, pick, err)
		}
	}
}
