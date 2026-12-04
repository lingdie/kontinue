package apiserver

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestFilesystemFallbackPlacement(t *testing.T) {
	ctx := context.Background()
	required := protocol.CompatibilityFingerprint{Architecture: "arm64", RunscVersion: "original"}
	for _, tc := range []struct {
		name                          string
		compatible, advertised, layer bool
		arch, mode                    string
		reads                         int
	}{
		{"memory first", true, true, true, "arm64", protocol.RestoreModeMemory, 0},
		{"old worker", false, false, true, "arm64", "", 0},
		{"wrong architecture", false, true, true, "amd64", "", 0},
		{"absent rootfs", false, true, false, "arm64", "", 1},
		{"filesystem restore", false, true, true, "arm64", protocol.RestoreModeFilesystemOnly, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := store.NewMemoryRuntimeCatalog()
			register := func(id string, fp protocol.CompatibilityFingerprint, supports bool) {
				t.Helper()
				if err := catalog.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: id, Fingerprint: fp, RemoteMemoryRestore: true, FilesystemRestore: supports}, time.Minute); err != nil {
					t.Fatal(err)
				}
				if err := catalog.RegisterIdleSlot(ctx, protocol.CarrierSlot{SlotID: "slot-" + id, NodeID: id, Tier: protocol.DefaultCarrierTier}); err != nil {
					t.Fatal(err)
				}
			}
			register("origin", protocol.CompatibilityFingerprint{Architecture: tc.arch, RunscVersion: "other"}, tc.advertised)
			if tc.compatible {
				register("memory", required, false)
			}
			reads := 0
			req := PlacementRequest{LifecycleID: "life", SnapshotID: "snap", OriginNodeID: "origin", RequiredFingerprint: &required, AllowFilesystemOnlyFallback: true,
				getManifest: func(context.Context, string) (*protocol.SnapshotManifest, error) {
					reads++
					mf := &protocol.SnapshotManifest{SnapshotID: "snap"}
					if tc.layer {
						mf.RootfsUpperTarSize = 2048
						mf.RootfsUpperTarHash = strings.Repeat("a", 64)
					}
					return mf, nil
				}}
			d, err := NewPlacementEngine(catalog, nil).SelectAndClaimSlot(ctx, req)
			if reads != tc.reads || (tc.mode == "" && (err == nil || d != nil)) || (tc.mode != "" && (err != nil || d.RestoreMode != tc.mode)) {
				t.Fatalf("placement=%v err=%v manifest reads=%d", d, err, reads)
			}
			if tc.mode == "" {
				if _, err := catalog.ReserveIdleSlot(ctx, "origin", protocol.DefaultCarrierTier, "next", false); err != nil {
					t.Fatalf("ineligible restore consumed the idle slot: %v", err)
				}
			}
		})
	}
}
