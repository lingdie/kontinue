package apiserver

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

type unreliableCAS struct {
	*storage.LocalFSBackend
	unreadable  string
	undeletable string
	deletes     int
}

func (c *unreliableCAS) GetManifest(ctx context.Context, id string) (*protocol.SnapshotManifest, error) {
	if id == c.unreadable {
		return nil, errors.New("temporary manifest failure")
	}
	return c.LocalFSBackend.GetManifest(ctx, id)
}
func (c *unreliableCAS) DeleteBlob(ctx context.Context, key string) error {
	c.deletes++
	if key == c.undeletable {
		return errors.New("temporary delete failure")
	}
	return c.LocalFSBackend.DeleteBlob(ctx, key)
}

func TestSnapshotGCRetriesWithoutDeletingSharedPages(t *testing.T) {
	ctx := context.Background()
	backend, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cas := &unreliableCAS{LocalFSBackend: backend}
	meta := store.NewMemoryMetadataStore()
	server := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog(), CAS: cas})
	save := func(id string, doomed bool, hashes ...string) {
		t.Helper()
		mf := &protocol.SnapshotManifest{SnapshotID: id, PagesImgTotalSize: int64(len(hashes))}
		for i, h := range hashes {
			mf.Chunks = append(mf.Chunks, protocol.ChunkRef{Offset: int64(i), Length: 1, Blake3Hash: h})
			if err := cas.PutBlob(ctx, storage.ChunkKey(h), strings.NewReader("x"), 1); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := cas.PutManifest(ctx, id, mf); err != nil {
			t.Fatal(err)
		}
		if err := meta.CreateSnapshot(ctx, &store.SnapshotRecord{SnapshotID: id, Superseded: doomed, TotalMemoryBytes: mf.PagesImgTotalSize}); err != nil {
			t.Fatal(err)
		}
	}
	save("old", true, "shared", "unreferenced", "publishing")
	save("active", false, "shared")
	cas.unreadable = "active"
	if err := server.collectSnapshots(ctx); err == nil || cas.deletes != 0 {
		t.Fatalf("incomplete mark: err=%v deletes=%d", err, cas.deletes)
	}
	cas.unreadable = ""
	pending := &store.SandboxRecord{SandboxID: "publisher", State: store.SandboxStateSuspending, PendingSnapshotID: "new"}
	if err := meta.CreateSandbox(ctx, pending); err != nil {
		t.Fatal(err)
	}
	if err := server.collectSnapshots(ctx); err == nil || cas.deletes != 0 {
		t.Fatalf("collection after publisher replacement: err=%v deletes=%d", err, cas.deletes)
	}
	publish, err := meta.LockSnapshotSet(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	deadline, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	err = server.collectSnapshots(deadline)
	cancel()
	save("new", false, "publishing")
	publish()
	if !errors.Is(err, context.DeadlineExceeded) || cas.deletes != 0 {
		t.Fatalf("GC overlapped pending upload: %v", err)
	}
	cas.undeletable = storage.ArtifactKey("old", protocol.ManifestFileName)
	if err := server.collectSnapshots(ctx); err == nil {
		t.Fatal("expected delete error")
	}
	if _, err := meta.GetSnapshot(ctx, "old"); err != nil {
		t.Fatal("lost retry record", err)
	}
	cas.undeletable = ""
	if err := server.collectSnapshots(ctx); err != nil {
		t.Fatal(err)
	}
	for hash, want := range map[string]bool{"shared": true, "unreferenced": false, "publishing": true} {
		got, err := cas.HasBlob(ctx, storage.ChunkKey(hash))
		if err != nil || got != want {
			t.Fatalf("chunk %s: exists=%t err=%v", hash, got, err)
		}
	}
	if _, err := meta.GetSnapshot(ctx, "old"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("candidate remains: %v", err)
	}
}

func TestDeleteSupersedesInterruptedSnapshotIntents(t *testing.T) {
	ctx := context.Background()
	meta := store.NewMemoryMetadataStore()
	server := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
	defer server.Close()

	for _, snap := range []*store.SnapshotRecord{
		{SnapshotID: "pending-suspend", Kind: protocol.SnapshotKindSessionSuspend},
		{SnapshotID: "pending-fork", Kind: protocol.SnapshotKindLiveFork},
	} {
		if err := meta.CreateSnapshot(ctx, snap); err != nil {
			t.Fatal(err)
		}
	}
	if err := meta.CreateSandbox(ctx, &store.SandboxRecord{
		SandboxID: "suspending", State: store.SandboxStateSuspending, ExecutionID: 1,
		LifecycleID: "suspend-life", PendingSnapshotID: "pending-suspend",
	}); err != nil {
		t.Fatal(err)
	}
	if err := meta.CreateSandbox(ctx, &store.SandboxRecord{
		SandboxID: "forking", State: store.SandboxStateFailed, ExecutionID: 1,
		LifecycleID: "fork-life", PendingFork: &store.PendingFork{SnapshotID: "pending-fork"},
	}); err != nil {
		t.Fatal(err)
	}

	if err := server.DeleteSandbox(ctx, "suspending"); err != nil {
		t.Fatal(err)
	}
	if err := server.DeleteSandbox(ctx, "forking"); err != nil {
		t.Fatal(err)
	}
	candidates, err := meta.ListGCandidateSnapshots(ctx)
	if err != nil || len(candidates) != 2 {
		t.Fatalf("interrupted snapshot intents were not made GC candidates: candidates=%+v err=%v", candidates, err)
	}
}

type beforeSandboxInsert struct {
	store.MetadataStore
	before func(context.Context) error
}

func (m beforeSandboxInsert) CreateSandbox(ctx context.Context, sb *store.SandboxRecord) error {
	if err := m.before(ctx); err != nil {
		return err
	}
	return m.MetadataStore.CreateSandbox(ctx, sb)
}

func TestRestorePinsSnapshotBeforeGCRechecksReachability(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := t.Context()
		id := "restore-pin-" + randHex(6)
		snap := &store.SnapshotRecord{SnapshotID: id, TenantID: localTenant, Kind: protocol.SnapshotKindPersistent, BaseImage: "image", SourceExecutionID: 3}
		if err := meta.CreateSnapshot(ctx, snap); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteSnapshot(t.Context(), id) })
		hook := beforeSandboxInsert{MetadataStore: meta, before: func(ctx context.Context) error {
			// DELETE can retire the snapshot after the create request selected it.
			if err := meta.MarkSnapshotSuperseded(ctx, id); err != nil {
				return err
			}
			check, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
			defer cancel()
			unlock, err := meta.LockSnapshotSet(check, true)
			if err == nil {
				unlock()
				return errors.New("GC could delete objects before the sandbox pinned the snapshot")
			}
			if check.Err() != context.DeadlineExceeded {
				return err
			}
			return nil
		}}
		server := NewServer(ServerConfig{Meta: hook, Catalog: store.NewMemoryRuntimeCatalog()})
		defer server.Close()
		_, err := server.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: id, SnapshotID: id})
		if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
			t.Fatalf("create did not reach placement: %v", err)
		}
		t.Cleanup(func() { _ = meta.DeleteSandbox(t.Context(), id) })
		// The lock is released before placement. The durable CREATING row now
		// protects the snapshot, including while there is no worker capacity.
		check, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		unlock, err := meta.LockSnapshotSet(check, true)
		if err != nil {
			t.Fatal(err)
		}
		defer unlock()
		candidates, err := meta.ListGCandidateSnapshots(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, candidate := range candidates {
			if candidate.SnapshotID == id {
				t.Fatal("a pinned snapshot remained eligible for deletion")
			}
		}
	})
}
