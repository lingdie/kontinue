//go:build linux

package arena

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"golang.org/x/sys/unix"
	"lukechampine.com/blake3"
)

// Run on a dedicated empty 32 MiB filesystem. Force a *real* partial write to
// a sparse restore view, with an unpublished local-only capture on the same FS.
func TestPageCachePressureDuringStagedCapture(t *testing.T) {
	base := os.Getenv("KONTINUE_TEST_L2_VOLUME")
	if base == "" {
		t.Skip("set KONTINUE_TEST_L2_VOLUME to a dedicated 32 MiB filesystem")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(base, &fs); err != nil {
		t.Fatal(err)
	}
	total := int64(fs.Blocks) * fs.Bsize
	if total < 20<<20 || total > 32<<20 {
		t.Fatalf("unexpected test filesystem capacity %d", total)
	}
	root, err := os.MkdirTemp(base, "arena-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	ctx := t.Context()
	manager, err := NewManager(ManagerConfig{L2CASDir: root, ViewsDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	raw := t.TempDir()
	original := bytes.Repeat([]byte("c"), 1<<20)
	for name, b := range map[string][]byte{protocol.GVisorCheckpointImg: []byte("sentry"), protocol.GVisorPagesMetaImg: []byte("meta"), protocol.GVisorPagesImg: original} {
		if err := os.WriteFile(filepath.Join(raw, name), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	var staged *protocol.SnapshotManifest
	var uri string
	interrupted := errors.New("capture staged before publication")
	_, _, err = manager.IngestRawCheckpoint(ctx, IngestOptions{SnapshotID: "stage", RawCheckpointDir: raw, Kind: protocol.SnapshotKindPersistent,
		BeforePublish: func(m *protocol.SnapshotManifest, u string) error { staged, uri = m, u; return interrupted }})
	if !errors.Is(err, interrupted) || staged == nil {
		t.Fatalf("stage: %v", err)
	}
	reader := func(mark byte, backing string) (*LazyPageReader, string) {
		t.Helper()
		data := bytes.Repeat([]byte{mark}, 2<<20)
		hash := fmt.Sprintf("%x", blake3.Sum256(data))
		mf := &protocol.SnapshotManifest{PagesImgTotalSize: int64(len(data)), ChunkSize: int32(len(data)), Chunks: []protocol.ChunkRef{{Length: int32(len(data)), Blake3Hash: hash}}}
		r, err := NewLazyPageReader(t.Context(), LazyReaderOptions{Manifest: mf, LocalCASDir: root, BackingFile: backing, RemoteStore: fixedChunkBackend{data: data}})
		if err != nil {
			t.Fatal(err)
		}
		return r, hash
	}
	var cold []string
	var recent string
	for i := range 7 {
		r, hash := reader(byte(i+1), filepath.Join(t.TempDir(), "view"))
		if err := r.WarmAll(ctx); err != nil {
			t.Fatal(err)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
		path := cachedPagePath(root, hash)
		if _, err := os.Stat(path); err != nil {
			t.Fatal(err)
		}
		if i < 6 {
			old := time.Now().Add(-48 * time.Hour)
			if err := os.Chtimes(path, old, old); err != nil {
				t.Fatal(err)
			}
			cold = append(cold, path)
		} else {
			recent = hash
		}
	}
	fault, _ := reader('r', filepath.Join(root, "staging", "live", "backing.pages"))
	defer fault.Close()
	filler, err := os.Create(filepath.Join(root, "allocated-by-other-work"))
	if err != nil {
		t.Fatal(err)
	}
	defer filler.Close()
	if err := unix.Statfs(root, &fs); err != nil {
		t.Fatal(err)
	}
	fill := int64(fs.Bavail)*fs.Bsize - (128 << 10)
	if fill <= 0 {
		t.Fatal("expected free blocks before fault")
	}
	if err := unix.Fallocate(int(filler.Fd()), 0, 0, fill); err != nil {
		t.Fatal(err)
	}
	if err := fault.WarmAll(ctx); err != nil {
		t.Fatal(err)
	}
	if err := fault.sparseFile.Sync(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(fault.sparseFile.Name())
	if err != nil || !bytes.Equal(got, bytes.Repeat([]byte("r"), 2<<20)) {
		t.Fatalf("restored bytes: %v", err)
	}
	var evicted int
	for _, file := range cold {
		if _, err := os.Stat(file); os.IsNotExist(err) {
			evicted++
		}
	}
	if evicted == 0 {
		t.Fatal("restore did not release downloaded pages")
	}
	if _, err := os.Stat(cachedPagePath(root, recent)); err != nil {
		t.Fatal("recent page was collected before cold pages", err)
	}
	if b, err := os.ReadFile(filepath.Join(root, storage.ChunkKey(staged.Chunks[0].Blake3Hash))); err != nil || !bytes.Equal(b, original) {
		t.Fatalf("collection modified staged page: %v", err)
	}
	if err := manager.RecoverCheckpoint(ctx, staged, uri); err != nil {
		t.Fatal(err)
	}
	view, tier, _, err := manager.PrepareRestoreView(ctx, staged, "replayed")
	if err != nil || tier != TierL2NVMe {
		t.Fatalf("local-only replay = %s, %v", tier, err)
	}
	defer manager.ReleaseView(view)
	if b, err := os.ReadFile(filepath.Join(view, protocol.GVisorPagesImg)); err != nil || !bytes.Equal(b, original) {
		t.Fatalf("replayed data mismatch: %v", err)
	}
	t.Logf("evicted %d cold 2 MiB pages; active page and unpublished 1 MiB capture restored", evicted)
}

func TestPageCacheDoesNotCollectAnActiveDownload(t *testing.T) {
	base := os.Getenv("KONTINUE_TEST_L2_INODES")
	if base == "" {
		t.Skip("set KONTINUE_TEST_L2_INODES to a dedicated 64-inode filesystem")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(base, &fs); err != nil || fs.Files != 64 {
		t.Fatalf("fixture requires 64 inodes: %v", err)
	}
	root, err := os.MkdirTemp(base, "cache-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	shard := filepath.Join(root, "ab")
	if err := os.Mkdir(shard, 0700); err != nil {
		t.Fatal(err)
	}
	draft := filepath.Join(shard, ".chunk-123456")
	if err := os.WriteFile(draft, []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	owner, err := os.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if err := unix.Flock(int(owner.Fd()), unix.LOCK_SH); err != nil {
		t.Fatal(err)
	}
	for i := 0; ; i++ {
		err := os.WriteFile(filepath.Join(root, fmt.Sprintf("other-%d", i)), nil, 0600)
		if errors.Is(err, unix.ENOSPC) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := reclaimPageCache(ctx, root, 4096); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("competing collector: %v", err)
	}
	if _, err := os.Stat(draft); err != nil {
		t.Fatal("lost an active writer", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	ok, err := reclaimPageCache(t.Context(), root, 4096)
	if err != nil || ok {
		t.Fatalf("an unrelated inode owner was charged to the cache: %v, %v", ok, err)
	}
	for _, path := range []string{draft, shard} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("abandoned writer left %s: %v", path, err)
		}
	}
}

func TestRestoreStartsWithNoFreeInodes(t *testing.T) {
	base := os.Getenv("KONTINUE_TEST_L2_INODES")
	if base == "" {
		t.Skip("set KONTINUE_TEST_L2_INODES to a dedicated 64-inode filesystem")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(base, &fs); err != nil || fs.Files != 64 {
		t.Fatalf("fixture requires 64 inodes: %v", err)
	}
	for _, operation := range []string{"view", "staging", "registration"} {
		t.Run(operation, func(t *testing.T) {
			root, err := os.MkdirTemp(base, "worker-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(root)
			views := t.TempDir()
			if operation == "view" {
				views = filepath.Join(root, "views")
			}
			m, err := NewManager(ManagerConfig{L2CASDir: root, ViewsDir: views})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			data := []byte("captured guest memory")
			sum := fmt.Sprintf("%x", blake3.Sum256(data))
			mf := &protocol.SnapshotManifest{SnapshotID: "local", ChunkSize: int32(len(data)), PagesImgTotalSize: int64(len(data)),
				Chunks: []protocol.ChunkRef{{Length: int32(len(data)), Blake3Hash: sum}}}
			if err := writeAtomicFile(filepath.Join(root, storage.ChunkKey(sum)), data); err != nil {
				t.Fatal(err)
			}
			for i := range 16 {
				b := []byte{byte(i)}
				if err := writeAtomicFile(cachedPagePath(root, fmt.Sprintf("%x", blake3.Sum256(b))), b); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; ; i++ {
				err := os.WriteFile(filepath.Join(root, fmt.Sprintf("unrelated-%d", i)), nil, 0600)
				if errors.Is(err, unix.ENOSPC) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if operation == "registration" {
				id, err := m.registerPageRequest(t.Context(), "view", views, mf.SnapshotID)
				if err != nil || id == (FileIdentity{}) {
					t.Fatalf("register under pressure: %v %v", id, err)
				}
				if _, err := m.registerPageRequest(t.Context(), "view", views, "different"); !errors.Is(err, os.ErrExist) {
					t.Fatalf("registration fence: %v", err)
				}
			} else {
				view, tier, _, err := m.PrepareRestoreView(t.Context(), mf, "view")
				if err != nil || tier != TierL2NVMe {
					t.Fatalf("restore under inode pressure = %s, %v", tier, err)
				}
				defer m.ReleaseView(view)
				if b, err := os.ReadFile(filepath.Join(view, protocol.GVisorPagesImg)); err != nil || !bytes.Equal(b, data) {
					t.Fatalf("restored bytes: %q %v", b, err)
				}
			}
			if _, err := os.Stat(filepath.Join(root, "unrelated-0")); err != nil {
				t.Fatal(err)
			}
		})
	}
}
