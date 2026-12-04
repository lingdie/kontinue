package arena

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"lukechampine.com/blake3"
)

type gatedBlob struct {
	storage.Backend
	entered chan struct{}
	release chan struct{}
}

type fixedChunkBackend struct {
	storage.Backend
	data []byte
}

func (b fixedChunkBackend) GetBlob(context.Context, string) ([]byte, error) {
	return append([]byte(nil), b.data...), nil
}

func TestLazyReaderVerifiesLocalAndRemoteChunkContent(t *testing.T) {
	good := []byte("valid chunk")
	sum := blake3.Sum256(good)
	hash := hex.EncodeToString(sum[:])
	mf := &protocol.SnapshotManifest{PagesImgTotalSize: int64(len(good)), ChunkSize: int32(len(good)), Chunks: []protocol.ChunkRef{{Offset: 0, Length: int32(len(good)), Blake3Hash: hash}}}

	local := t.TempDir()
	localPath := filepath.Join(local, storage.ChunkKey(hash))
	if err := os.MkdirAll(filepath.Dir(localPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(localPath, []byte("corrupted local"), 0o600); err != nil {
		t.Fatal(err)
	}
	r, err := NewLazyPageReader(LazyReaderOptions{Manifest: mf, LocalCASDir: local, BackingFile: filepath.Join(t.TempDir(), "pages"), RemoteStore: fixedChunkBackend{data: good}})
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len(good))
	if _, err := r.ReadAt(context.Background(), buf, 0); err != nil || string(buf) != string(good) {
		t.Fatalf("did not recover from a corrupt local chunk: data=%q err=%v", buf, err)
	}
	_ = r.Close()

	badReader, err := NewLazyPageReader(LazyReaderOptions{Manifest: mf, LocalCASDir: t.TempDir(), BackingFile: filepath.Join(t.TempDir(), "pages"), RemoteStore: fixedChunkBackend{data: []byte("corrupt remote")}})
	if err != nil {
		t.Fatal(err)
	}
	defer badReader.Close()
	if _, err := badReader.ReadAt(context.Background(), make([]byte, len(good)), 0); err == nil {
		t.Fatal("accepted a remote chunk with the wrong BLAKE3 hash")
	}
}

func (b gatedBlob) GetBlob(ctx context.Context, key string) ([]byte, error) {
	b.entered <- struct{}{}
	select {
	case <-b.release:
		return []byte("same"), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestConcurrentFaultsWithRepeatedChunkAtDifferentOffsets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	remote := gatedBlob{entered: make(chan struct{}, 2), release: make(chan struct{})}
	sum := blake3.Sum256([]byte("same"))
	hash := hex.EncodeToString(sum[:])
	mf := &protocol.SnapshotManifest{PagesImgTotalSize: 8, ChunkSize: 4, Chunks: []protocol.ChunkRef{
		{Offset: 0, Length: 4, Blake3Hash: hash}, {Index: 1, Offset: 4, Length: 4, Blake3Hash: hash},
	}}
	r, err := NewLazyPageReader(LazyReaderOptions{Manifest: mf, LocalCASDir: t.TempDir(), BackingFile: filepath.Join(t.TempDir(), "pages"), RemoteStore: remote})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	results := make(chan error, 2)
	for _, off := range []int64{0, 4} {
		go func() {
			buf := make([]byte, 4)
			n, err := r.ReadAt(ctx, buf, off)
			if err == nil && (n != 4 || string(buf) != "same") {
				err = fmt.Errorf("offset %d: read %d bytes %q", off, n, buf)
			}
			results <- err
		}()
	}
	for range 2 {
		select {
		case <-remote.entered:
		case <-ctx.Done():
			t.Fatal("two distinct offsets did not enter materialization")
		}
	}
	close(remote.release)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if r.copiedBytes.Load() != 8 {
		t.Fatalf("copied %d bytes", r.copiedBytes.Load())
	}
}

func TestIncompletePageMapCannotBecomeAZeroPage(t *testing.T) {
	ctx := t.Context()
	remote, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	local := t.TempDir()
	manager, err := NewManager(ManagerConfig{L2CASDir: local, RemoteStore: remote})
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	bad := protocol.SnapshotManifest{
		SnapshotID: "map-proof", SchemaVersion: 1, IncludeMemory: true, ChunkSize: 4,
		PagesImgTotalSize: 4, DirtyMemoryBytes: 4, DirtyChunkCount: 1,
		Chunks: []protocol.ChunkRef{{Length: 4}},
	}
	if _, err := remote.PutManifest(ctx, bad.SnapshotID, &bad); err != nil {
		t.Fatal(err)
	}
	backing := filepath.Join(t.TempDir(), "pages.img")
	if _, err := NewLazyPageReader(LazyReaderOptions{Manifest: &bad, BackingFile: backing}); err == nil {
		t.Fatal("reader exposed an implicit zero page")
	}
	if _, err := os.Stat(backing); !os.IsNotExist(err) {
		t.Fatalf("unexpected backing file: %v", err)
	}
	if _, err := manager.ResolveManifest(ctx, bad.SnapshotID); err == nil {
		t.Fatal("published invalid remote map")
	}
	localBackend, err := storage.NewLocalFSBackend(local)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := localBackend.PutManifest(ctx, bad.SnapshotID, &bad); err != nil {
		t.Fatal(err)
	}
	bad.Chunks[0].Blake3Hash = fmt.Sprintf("%x", blake3.Sum256([]byte("page")))
	if _, err := remote.PutManifest(ctx, bad.SnapshotID, &bad); err != nil {
		t.Fatal(err)
	}
	got, err := manager.ResolveManifest(ctx, bad.SnapshotID)
	if err != nil || got.Chunks[0].Blake3Hash != bad.Chunks[0].Blake3Hash {
		t.Fatalf("did not recover from durable map: %v", err)
	}
	repaired, err := localBackend.GetManifest(ctx, bad.SnapshotID)
	if err != nil || repaired.Chunks[0].Blake3Hash != bad.Chunks[0].Blake3Hash {
		t.Fatalf("local map was not repaired: %v", err)
	}
}
