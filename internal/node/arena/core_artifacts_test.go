package arena

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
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
		if _, _, _, err := m.PrepareRestoreView(ctx, mf, "view-bad"); err == nil {
			t.Fatal("restored inconsistent page metadata")
		}
		for _, path := range []string{filepath.Join(filepath.Dir(local), protocol.GVisorPagesMetaImg), filepath.Join(root, "views", "view-bad")} {
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("retained %s: %v", path, err)
			}
		}
	}
	put(protocol.GVisorPagesMetaImg, meta)
	path, _, _, err := m.PrepareRestoreView(ctx, mf, "view-good")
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
	recovered, tier, _, err := m.PrepareRestoreView(ctx, mf, "bad-pin")
	if err != nil || tier != TierL2NVMe {
		t.Fatalf("corrupt pin fallback: %s, %v", tier, err)
	}
	defer m.ReleaseView(recovered)
	if _, err := m.PrewarmToL1Tmpfs(ctx, mf); err != nil {
		t.Fatal(err)
	}
	warm, tier, copied, err := m.PrepareRestoreView(ctx, mf, "repaired-pin")
	if err != nil || tier != TierL1Tmpfs || copied != 0 {
		t.Fatalf("rebuilt pin: %s, %d, %v", tier, copied, err)
	}
	defer m.ReleaseView(warm)
}

func TestPublishedManifestRejectsChangedPagesAndRepairsStalePin(t *testing.T) {
	ctx := t.Context()
	remote, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(ManagerConfig{L1TmpfsDir: t.TempDir(), L2CASDir: t.TempDir(), ViewsDir: t.TempDir(), NodeID: "worker", RemoteStore: remote})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	raw := t.TempDir()
	for name, body := range map[string]string{protocol.GVisorCheckpointImg: "checkpoint", protocol.GVisorPagesMetaImg: "", protocol.GVisorPagesImg: "good"} {
		if err := os.WriteFile(filepath.Join(raw, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	mf, _, err := m.IngestRawCheckpoint(ctx, IngestOptions{SnapshotID: "capture", Kind: protocol.SnapshotKindPersistent, RawCheckpointDir: raw})
	if err != nil {
		t.Fatal(err)
	}
	digest, err := mf.CheckpointDigest()
	if err != nil {
		t.Fatal(err)
	}
	changed := *mf
	changed.Chunks = append([]protocol.ChunkRef(nil), mf.Chunks...)
	changed.Chunks[0].Blake3Hash = fmt.Sprintf("%x", blake3.Sum256([]byte("oops")))
	key := storage.ChunkKey(changed.Chunks[0].Blake3Hash)
	if err := remote.PutBlob(ctx, key, bytes.NewReader([]byte("oops")), 4); err != nil {
		t.Fatal(err)
	}
	if _, err := remote.PutManifest(ctx, mf.SnapshotID, &changed); err != nil {
		t.Fatal(err)
	}
	// Simulate damage on disk after this same controller published the snapshot.
	badManifest, err := json.Marshal(&changed)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(mf.SnapshotID, protocol.ManifestFileName))
	if err := os.WriteFile(path, badManifest, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := m.PrewarmToL1Tmpfs(ctx, &changed); err != nil {
		t.Fatal(err)
	}
	if _, err := m.ResolvePublishedManifest(ctx, mf.SnapshotID, digest); err == nil {
		t.Fatal("accepted a different page map of the same size and timestamp")
	}
	if _, err := remote.PutManifest(ctx, mf.SnapshotID, mf); err != nil {
		t.Fatal(err)
	}
	fixed, err := m.ResolvePublishedManifest(ctx, mf.SnapshotID, digest)
	if err != nil || !sameCheckpointManifest(fixed, mf) {
		t.Fatalf("failed to repair from the published image: %v", err)
	}
	view, tier, _, err := m.PrepareRestoreView(ctx, fixed, "repaired")
	if err != nil {
		t.Fatal(err)
	}
	if tier == TierL1Tmpfs {
		t.Fatal("accepted an L1 pin created from the incorrect map")
	}
	got, err := os.ReadFile(filepath.Join(view, protocol.GVisorPagesImg))
	if err != nil || string(got) != "good" {
		t.Fatalf("restored %q: %v", got, err)
	}
}

// A real FUSE mount and a memory cgroup keep this exercise out of the default suite.
func TestLargeCoreRestoreUnderMemoryLimit(t *testing.T) {
	if os.Getenv("KONTINUE_TEST_LARGE_CORE") != "1" {
		t.Skip("run in a 96 MiB Linux cgroup with /dev/fuse")
	}
	remote, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	m, err := NewManager(ManagerConfig{L2CASDir: root, ViewsDir: t.TempDir(), RemoteStore: remote})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	raw := t.TempDir()
	f, err := os.Create(filepath.Join(raw, protocol.GVisorCheckpointImg))
	if err != nil {
		t.Fatal(err)
	}
	block := bytes.Repeat([]byte("01234567"), 8192)
	const size = 160 << 20
	for i := 0; i < size; i += len(block) {
		if _, err := f.Write(block); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	for name, s := range map[string]string{protocol.GVisorPagesMetaImg: "meta", protocol.GVisorPagesImg: "guest page"} {
		if err := os.WriteFile(filepath.Join(raw, name), []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	mf, _, err := m.IngestRawCheckpoint(t.Context(), IngestOptions{SnapshotID: "large-core", Kind: protocol.SnapshotKindPersistent, RawCheckpointDir: raw})
	if err != nil {
		t.Fatal(err)
	}
	core := coreBlobs(mf)[0]
	local := filepath.Join(root, core.key)
	verify := func(path string) {
		t.Helper()
		f, err := os.Open(filepath.Join(path, protocol.GVisorCheckpointImg))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if err := storage.CopyVerifiedBlob(io.Discard, f, core.key, core.hash, core.size); err != nil {
			t.Fatal(err)
		}
	}
	path, tier, copied, err := m.PrepareRestoreView(t.Context(), mf, "local-view")
	if err != nil || tier != TierL2NVMe || copied < size {
		t.Fatalf("local restore: %s %d %v", tier, copied, err)
	}
	verify(path)
	if err := m.ReleaseView(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(local); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, storage.ChunkKey(mf.Chunks[0].Blake3Hash))); err != nil {
		t.Fatal(err)
	}
	path, tier, copied, err = m.PrepareRestoreView(t.Context(), mf, "cold-view")
	if err != nil || tier != TierL3ArenaFS || copied != 0 {
		t.Fatalf("cold restore: %s %d %v", tier, copied, err)
	}
	// The open view keeps its checked bytes across an atomic cache replacement.
	if err := writeAtomicFile(local, []byte("superseded inode")); err != nil {
		t.Fatal(err)
	}
	verify(path)
	if err := m.ReleaseView(path); err != nil {
		t.Fatal(err)
	}
}
