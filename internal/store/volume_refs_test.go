package store_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestVolumeAttachmentLifecycle(t *testing.T) {
	t.Run("memory", func(t *testing.T) { checkVolumeAttachments(t, store.NewMemoryMetadataStore()) })
	t.Run("postgres", func(t *testing.T) {
		dsn := os.Getenv("KONTINUE_TEST_POSTGRES")
		if dsn == "" {
			t.Skip("set KONTINUE_TEST_POSTGRES to a disposable PostgreSQL database")
		}
		db, err := store.NewPostgresMetadataStore(context.Background(), dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(db.Close)
		if err := db.Migrate(context.Background()); err != nil {
			t.Fatal(err)
		}
		checkVolumeAttachments(t, db)
	})
}

func checkVolumeAttachments(t *testing.T, db store.MetadataStore) {
	ctx := context.Background()
	newVolume := func(id, tenant string) *store.VolumeRecord {
		t.Helper()
		v := &store.VolumeRecord{VolumeID: id, TenantID: tenant}
		if err := db.CreateVolume(ctx, v); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.DeleteVolume(ctx, v) })
		got, err := db.GetVolume(ctx, id)
		if err != nil || got.StorageID == "" || got.StorageID != v.StorageID {
			t.Fatalf("backing identity missing after create: %v", err)
		}
		return got
	}
	v := newVolume("vol-fixture", "alice")
	mounts := []protocol.VolumeMount{{VolumeID: v.VolumeID, MountPath: "/data"}}
	src := &store.SandboxRecord{SandboxID: "volume-source", State: store.SandboxStateSuspended, TenantID: "bob", Volumes: mounts}
	if err := db.CreateSandbox(ctx, src); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("foreign mount on create: %v", err)
	}
	src.Volumes = nil
	if err := db.CreateSandbox(ctx, src); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.DeleteSandbox(ctx, src.SandboxID) })
	src.PendingFork = &store.PendingFork{Children: []store.ForkChildConfig{{Volumes: mounts}}}
	if err := db.SaveSandbox(ctx, src); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("foreign mount in fork intent: %v", err)
	}
	// A suspended parent protects volumes explicitly selected for its pending fork.
	if err := db.DeleteVolume(ctx, v); err != nil {
		t.Fatal(err)
	}
	replacement := newVolume(v.VolumeID, "bob")
	if replacement.StorageID == v.StorageID {
		t.Fatal("recreated volume reused backing directory")
	}
	if err := db.DeleteVolume(ctx, v); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("stale delete: %v", err)
	}
	if err := db.SaveSandbox(ctx, src); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteVolume(ctx, replacement); !errors.Is(err, store.ErrTransitionLocked) {
		t.Fatalf("delete during fork: %v", err)
	}
	child := &store.SandboxRecord{SandboxID: "volume-child", TenantID: "bob", State: store.SandboxStateCreating, Volumes: mounts}
	if err := db.CommitFork(ctx, src, []*store.SandboxRecord{child}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.DeleteSandbox(ctx, child.SandboxID) })
	if err := db.DeleteVolume(ctx, replacement); !errors.Is(err, store.ErrTransitionLocked) {
		t.Fatalf("delete after fork: %v", err)
	}
	if err := db.DeleteSandbox(ctx, child.SandboxID); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteVolume(ctx, replacement); err != nil {
		t.Fatal(err)
	}

	for i := range 12 {
		id := fmt.Sprintf("race-volume-%d", i)
		v := newVolume(id, "alice")
		sb := &store.SandboxRecord{SandboxID: "sb-" + id, TenantID: "alice", State: store.SandboxStateCreating,
			Volumes: []protocol.VolumeMount{{VolumeID: id, MountPath: "/data"}}}
		t.Cleanup(func() { _ = db.DeleteSandbox(ctx, sb.SandboxID) })
		start := make(chan struct{})
		created := make(chan error, 1)
		go func() { <-start; created <- db.CreateSandbox(ctx, sb) }()
		close(start)
		deleted := db.DeleteVolume(ctx, v)
		inserted := <-created
		if !((deleted == nil && errors.Is(inserted, store.ErrNotFound)) ||
			(inserted == nil && errors.Is(deleted, store.ErrTransitionLocked))) {
			t.Fatalf("inconsistent concurrent result: create=%v delete=%v", inserted, deleted)
		}
	}
}
