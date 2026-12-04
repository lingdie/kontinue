package hydrator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"lukechampine.com/blake3"
)

type stagedLayerDriver struct {
	inspectingDriver
	started bool
	layer   []byte
}

func (d *stagedLayerDriver) SwapAndStartSandboxContainer(_ context.Context, opts SwapContainerOptions) (string, string, error) {
	d.started = true
	if opts.RestoreMode == protocol.RestoreModeFilesystemOnly {
		data, err := os.ReadFile(opts.RootfsLayerPath)
		if err != nil {
			return "", "", err
		}
		d.layer = data
	}
	return "", "", errors.New("fixture stopped before guest launch")
}

func TestActivationChecksResolvedManifestBeforeClaim(t *testing.T) {
	node := protocol.CompatibilityFingerprint{Architecture: "amd64", CPUProfileHash: "cpu", RunscVersion: "runsc version new"}
	for _, tc := range []struct {
		name, mode, arch, version string
		memory, layer, start      bool
	}{
		{"stale assignment", protocol.RestoreModeMemory, "amd64", "old", true, true, false},
		{"missing snapshot architecture", protocol.RestoreModeMemory, "", node.RunscVersion, true, true, false},
		{"missing memory artifact", protocol.RestoreModeMemory, "amd64", node.RunscVersion, false, true, false},
		{"filesystem wrong architecture", protocol.RestoreModeFilesystemOnly, "arm64", "old", true, true, false},
		{"filesystem missing layer", protocol.RestoreModeFilesystemOnly, "amd64", "old", true, false, false},
		{"filesystem across runtime versions", protocol.RestoreModeFilesystemOnly, "amd64", "old", false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			remote, err := storage.NewLocalFSBackend(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			views := t.TempDir()
			manager, err := arena.NewManager(arena.ManagerConfig{L1TmpfsDir: t.TempDir(), L2CASDir: t.TempDir(), ViewsDir: views, RemoteStore: remote})
			if err != nil {
				t.Fatal(err)
			}
			defer manager.Shutdown()
			driver := &stagedLayerDriver{}
			s := NewService(ServiceConfig{ScratchDir: t.TempDir(), Driver: driver, Arena: manager, Fingerprint: node})
			req := &protocol.ActivateSlotRequest{Slot: protocol.CarrierSlot{SlotID: "slot"}, SandboxID: "box", ExecutionID: 1, LifecycleID: "life", SnapshotID: "snap", RestoreMode: tc.mode}
			if _, err := s.ActivateSlot(ctx, req); status.Code(err) != codes.Unavailable || s.ActiveCount() != 0 {
				t.Fatalf("manifest not yet available: got %v, claims=%d", err, s.ActiveCount())
			}
			fp := node
			fp.Architecture, fp.RunscVersion = tc.arch, tc.version
			mf := &protocol.SnapshotManifest{SnapshotID: req.SnapshotID, Fingerprint: fp, IncludeMemory: tc.memory}
			data := []byte("captured filesystem")
			if tc.layer {
				mf.RootfsUpperTarHash = fmt.Sprintf("%x", blake3.Sum256(data))
				mf.RootfsUpperTarSize = int64(len(data))
				if err := remote.PutBlob(ctx, storage.ArtifactKey(req.SnapshotID, protocol.RootfsUpperTar), bytes.NewReader(data), int64(len(data))); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := remote.PutManifest(ctx, req.SnapshotID, mf); err != nil {
				t.Fatal(err)
			}
			req.ManifestDigest, err = mf.CheckpointDigest()
			if err != nil {
				t.Fatal(err)
			}
			_, err = s.ActivateSlot(ctx, req)
			if driver.started != tc.start {
				t.Fatalf("driver started=%v: %v", driver.started, err)
			}
			if tc.start {
				if !bytes.Equal(driver.layer, data) {
					t.Fatal("driver received a different filesystem layer")
				}
				return
			}
			if status.Code(err) != codes.FailedPrecondition || s.ActiveCount() != 0 {
				t.Fatalf("got %v, claims=%d", err, s.ActiveCount())
			}
			for _, dir := range []string{views, s.cfg.ScratchDir} {
				items, err := os.ReadDir(dir)
				if err != nil || len(items) != 0 {
					t.Fatalf("unexpected activation artifacts in %s: %v, %v", filepath.Base(dir), items, err)
				}
			}
		})
	}
}
