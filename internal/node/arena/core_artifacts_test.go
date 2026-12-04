package arena

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"lukechampine.com/blake3"
)

func TestRestoreRepairsCoreCacheOnlyFromVerifiedObjects(t *testing.T) {
	ctx := context.Background()
	remote, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	m, err := NewManager(ManagerConfig{L1TmpfsDir: t.TempDir(), L2CASDir: root, ViewsDir: filepath.Join(root, "views"), RemoteStore: remote})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	checkpoint, meta := []byte("expected checkpoint"), []byte("expected meta")
	mf := &protocol.SnapshotManifest{SnapshotID: "cache-repair", IncludeMemory: true,
		CheckpointImgSize: int64(len(checkpoint)), CheckpointImgHash: fmt.Sprintf("%x", blake3.Sum256(checkpoint)),
		PagesMetaImgSize: int64(len(meta)), PagesMetaImgHash: fmt.Sprintf("%x", blake3.Sum256(meta))}
	if _, err := remote.PutManifest(ctx, mf.SnapshotID, mf); err != nil {
		t.Fatal(err)
	}
	put := func(name string, data []byte) {
		t.Helper()
		if err := remote.PutBlob(ctx, storage.ArtifactKey(mf.SnapshotID, name), bytes.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
	}
	put(protocol.GVisorCheckpointImg, checkpoint)
	local := filepath.Join(root, storage.ArtifactKey(mf.SnapshotID, protocol.GVisorCheckpointImg))
	if err := writeAtomicFile(local, bytes.Repeat([]byte{'x'}, len(checkpoint))); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{meta[:2], bytes.Repeat([]byte{'x'}, len(meta)), append(bytes.Clone(meta), 'x')} {
		put(protocol.GVisorPagesMetaImg, bad)
		if _, _, _, _, err := m.PrepareRestoreView(ctx, mf.SnapshotID, "view-bad"); err == nil {
			t.Fatal("restored inconsistent page metadata")
		}
		for _, path := range []string{filepath.Join(filepath.Dir(local), protocol.GVisorPagesMetaImg), filepath.Join(root, "views", "view-bad")} {
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("retained %s: %v", path, err)
			}
		}
	}
	put(protocol.GVisorPagesMetaImg, meta)
	path, _, _, _, err := m.PrepareRestoreView(ctx, mf.SnapshotID, "view-good")
	if err != nil {
		t.Fatal(err)
	}
	defer m.ReleaseView(path)
	for name, want := range map[string][]byte{protocol.GVisorCheckpointImg: checkpoint, protocol.GVisorPagesMetaImg: meta} {
		for _, dir := range []string{path, filepath.Dir(local)} {
			got, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%s: got %q, %v", name, got, err)
			}
		}
	}

	pin, err := m.PrewarmToL1Tmpfs(ctx, mf)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pin, protocol.GVisorPagesMetaImg), bytes.Repeat([]byte{'x'}, len(meta)), 0600); err != nil {
		t.Fatal(err)
	}
	recovered, tier, _, _, err := m.PrepareRestoreView(ctx, mf.SnapshotID, "bad-pin")
	if err != nil || tier != TierL2NVMe {
		t.Fatalf("corrupt pin fallback: %s, %v", tier, err)
	}
	defer m.ReleaseView(recovered)
	if _, err := m.PrewarmToL1Tmpfs(ctx, mf); err != nil {
		t.Fatal(err)
	}
	warm, tier, _, copied, err := m.PrepareRestoreView(ctx, mf.SnapshotID, "repaired-pin")
	if err != nil || tier != TierL1Tmpfs || copied != 0 {
		t.Fatalf("rebuilt pin: %s, %d, %v", tier, copied, err)
	}
	defer m.ReleaseView(warm)
}
