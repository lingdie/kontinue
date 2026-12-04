package arena

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"lukechampine.com/blake3"
)

func TestDownloadedPagesServeLocalRestoresAndPeersOutsideCaptureStorage(t *testing.T) {
	root := t.TempDir()
	data := []byte("cross-node page")
	sum := fmt.Sprintf("%x", blake3.Sum256(data))
	mf := &protocol.SnapshotManifest{SnapshotID: "downloaded", PagesImgTotalSize: int64(len(data)), ChunkSize: int32(len(data)),
		Chunks: []protocol.ChunkRef{{Length: int32(len(data)), Blake3Hash: sum}}}
	reader, err := NewLazyPageReader(t.Context(), LazyReaderOptions{Manifest: mf, LocalCASDir: root, BackingFile: filepath.Join(t.TempDir(), "paging"), RemoteStore: fixedChunkBackend{data: data}})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if err := reader.WarmAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	captured, downloaded := filepath.Join(root, storage.ChunkKey(sum)), cachedPagePath(root, sum)
	if _, err := os.Stat(captured); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("download claimed capture namespace: %v", err)
	}
	if b, err := os.ReadFile(downloaded); err != nil || !bytes.Equal(data, b) {
		t.Fatalf("downloaded page %q %v", b, err)
	}
	// The worker is a different process from the pager and has no upstream.
	worker, err := NewManager(ManagerConfig{L2CASDir: root, ViewsDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	if err := worker.writeCheckpointManifest(mf); err != nil {
		t.Fatal(err)
	}
	if ok, err := worker.CanRestoreLocally(t.Context(), mf.SnapshotID); err != nil || !ok {
		t.Fatalf("local placement = %v, %v", ok, err)
	}
	view, tier, _, err := worker.PrepareRestoreView(t.Context(), mf, "offline")
	if err != nil || tier != TierL2NVMe {
		t.Fatalf("offline restore = %s, %v", tier, err)
	}
	defer worker.ReleaseView(view)
	// Corrupt capture data cannot hide the verified alternate copy on a peer.
	if err := writeAtomicFile(captured, bytes.Repeat([]byte{'x'}, len(data))); err != nil {
		t.Fatal(err)
	}
	if b, err := worker.ReadLocalChunk(sum); err != nil || !bytes.Equal(b, data) {
		t.Fatalf("peer read = %q, %v", b, err)
	}
	healed, _, _, err := worker.PrepareRestoreView(t.Context(), mf, "repair")
	if err != nil {
		t.Fatal(err)
	}
	defer worker.ReleaseView(healed)
	if b, err := os.ReadFile(captured); err != nil || !bytes.Equal(data, b) {
		t.Fatalf("capture repair = %q, %v", b, err)
	}
	if err := os.Remove(downloaded); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(view, protocol.GVisorPagesImg)); err != nil || !bytes.Equal(b, data) {
		t.Fatalf("released cache damaged the view: %q, %v", b, err)
	}
}

func TestPeerServesOnlyBoundedRegularPages(t *testing.T) {
	root := t.TempDir()
	m, err := NewManager(ManagerConfig{L2CASDir: root})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	data := bytes.Repeat([]byte{'p'}, protocol.DefaultChunkSize+1)
	sum := fmt.Sprintf("%x", blake3.Sum256(data))
	path := cachedPagePath(root, sum)
	if err := writeAtomicFile(path, data); err != nil {
		t.Fatal(err)
	}
	if data, err := m.ReadLocalChunk(sum); data != nil || !errors.Is(err, storage.ErrBlobIntegrity) {
		t.Fatalf("served oversized page: %d %v", len(data), err)
	}
	mf := protocol.SnapshotManifest{SnapshotID: "oversized", ChunkSize: int32(len(data)), PagesImgTotalSize: int64(len(data)),
		Chunks: []protocol.ChunkRef{{Length: int32(len(data)), Blake3Hash: sum}}}
	if err := mf.ValidatePageMap(); err == nil {
		t.Fatal("accepted a page that exceeds the producer and peer limit")
	}
	data = data[:protocol.DefaultChunkSize]
	sum = fmt.Sprintf("%x", blake3.Sum256(data))
	canonical, cached := localChunkPaths(root, sum)[0], cachedPagePath(root, sum)
	if err := os.MkdirAll(filepath.Dir(canonical), 0700); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(canonical, 0600); err != nil {
		t.Fatal(err)
	}
	if err := writeAtomicFile(cached, data); err != nil {
		t.Fatal(err)
	}
	if b, err := m.ReadLocalChunk(sum); err != nil || !bytes.Equal(b, data) {
		t.Fatalf("read alternate full-size page: %d %v", len(b), err)
	}
}
