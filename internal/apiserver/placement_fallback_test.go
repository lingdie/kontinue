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
	required := protocol.CompatibilityFingerprint{Architecture: "arm64", CPUProfileHash: "cpu", RunscVersion: "original", Arm64NoPauth: new(true)}
	for _, tc := range []struct {
		name                          string
		compatible, advertised, layer bool
		arch, manifestArch, mode      string
		reads                         int
	}{
		{"memory first", true, true, true, "arm64", "arm64", protocol.RestoreModeMemory, 0},
		{"old worker", false, false, true, "arm64", "arm64", "", 0},
		{"wrong architecture", false, true, true, "amd64", "arm64", "", 0},
		{"absent rootfs", false, true, false, "arm64", "arm64", "", 1},
		{"unknown layer architecture", false, true, true, "arm64", "", "", 1},
		{"conflicting layer architecture", false, true, true, "arm64", "amd64", "", 1},
		{"filesystem restore", false, true, true, "arm64", "arm64", protocol.RestoreModeFilesystemOnly, 1},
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
			req := PlacementRequest{LifecycleID: "life", SnapshotID: "snap", OriginNodeID: "origin", RequiredFingerprint: required, AllowFilesystemOnlyFallback: true,
				getManifest: func(context.Context, string) (*protocol.SnapshotManifest, error) {
					reads++
					mf := &protocol.SnapshotManifest{SnapshotID: "snap", Fingerprint: protocol.CompatibilityFingerprint{Architecture: tc.manifestArch}}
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

func TestEmptyPageImageRestoreUsesManifestMode(t *testing.T) {
	fp := protocol.CompatibilityFingerprint{Architecture: "amd64", CPUProfileHash: "cpu", RunscVersion: "runsc version build"}
	for _, tc := range []struct {
		name          string
		memory, optIn bool
		want          string
	}{
		{"empty memory image", true, true, protocol.RestoreModeMemory},
		{"only a filesystem layer", false, true, protocol.RestoreModeFilesystemOnly},
		{"memory required", false, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cat := store.NewMemoryRuntimeCatalog()
			node := protocol.NodeHeartbeat{NodeID: "node", Fingerprint: fp, FilesystemRestore: true, RemoteMemoryRestore: true}
			if err := cat.UpsertNodeHeartbeat(ctx, node, time.Minute); err != nil {
				t.Fatal(err)
			}
			if err := cat.RegisterIdleSlot(ctx, protocol.CarrierSlot{SlotID: "slot", NodeID: node.NodeID}); err != nil {
				t.Fatal(err)
			}
			reads := 0
			req := PlacementRequest{RequiredFingerprint: fp, LifecycleID: "life", SnapshotID: "snap", emptyPageImage: true,
				AllowFilesystemOnlyFallback: tc.optIn,
				getManifest: func(context.Context, string) (*protocol.SnapshotManifest, error) {
					reads++
					return &protocol.SnapshotManifest{SnapshotID: "snap", IncludeMemory: tc.memory, Fingerprint: fp,
						RootfsUpperTarSize: 512, RootfsUpperTarHash: strings.Repeat("a", 64)}, nil
				}}
			decision, err := NewPlacementEngine(cat, nil).SelectAndClaimSlot(ctx, req)
			if reads != 1 {
				t.Fatalf("read the same manifest %d times", reads)
			}
			if tc.want == "" {
				if err != errMemoryCheckpointUnavailable {
					t.Fatalf("memory requirement: %v", err)
				}
				if n, err := cat.CountIdleSlots(ctx, "node", protocol.DefaultCarrierTier); err != nil || n != 1 {
					t.Fatalf("idle slots=%d: %v", n, err)
				}
			} else if err != nil || decision.RestoreMode != tc.want {
				t.Fatalf("placement=%+v, %v", decision, err)
			}
		})
	}
}
