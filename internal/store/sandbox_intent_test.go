package store

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestPostgresSnapshotIntentNeedsOnlyOneConnection(t *testing.T) {
	dsn := os.Getenv("KONTINUE_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("set KONTINUE_TEST_POSTGRES to a disposable PostgreSQL database")
	}
	ctx := t.Context()
	db, err := NewPostgresMetadataStore(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	id := "intent-" + rand.Text()
	sb := &SandboxRecord{SandboxID: id, TenantID: "owner", ActiveSnapshotID: id, State: SandboxStateCreating,
		Volumes: []protocol.VolumeMount{{VolumeID: id, MountPath: "/data"}}}
	vol := &VolumeRecord{VolumeID: id, TenantID: sb.TenantID}
	if err := db.CreateVolume(ctx, vol); err != nil {
		t.Fatal(err)
	}
	defer db.DeleteVolume(ctx, vol)
	if err := db.CreateTemplate(ctx, &TemplateRecord{TemplateID: id, GoldenSnapshotID: id}); err != nil {
		t.Fatal(err)
	}
	defer db.DeleteTemplate(ctx, id)
	if err := db.CreateSnapshot(ctx, &SnapshotRecord{SnapshotID: id, TemplateID: id}); err != nil {
		t.Fatal(err)
	}
	defer db.DeleteSnapshot(ctx, id)
	defer db.DeleteSandbox(ctx, id)

	cfg := db.pool.Config()
	cfg.MaxConns = 1
	ordinary, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ordinary.Close()
	held, err := ordinary.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	// Occupy the only ordinary metadata connection. An additional query or
	// insert on that pool would wait behind it until the deadline.
	store := &PostgresMetadataStore{pool: ordinary, locks: db.locks, snapshotLocks: db.snapshotLocks}
	deadline, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	build := func(sources SandboxSources) (*SandboxRecord, error) {
		tpl, err := sources.GetTemplate(deadline, id)
		if err != nil {
			return nil, err
		}
		if _, err := sources.GetSnapshot(deadline, tpl.GoldenSnapshotID); err != nil {
			return nil, err
		}
		// Legacy snapshot ownership may also need a sandbox lookup.
		if _, err := sources.GetSandbox(deadline, id); !errors.Is(err, ErrNotFound) {
			t.Fatalf("unexpected existing intent: %v", err)
		}
		return sb, nil
	}
	sb.TenantID = "other"
	if err := store.CreateSandboxFromSnapshot(deadline, build); !errors.Is(err, ErrNotFound) {
		t.Fatalf("foreign volume accepted or metadata pool needed: %v", err)
	}
	sb.TenantID = vol.TenantID
	if err := store.CreateSandboxFromSnapshot(deadline, build); err != nil {
		t.Fatal(err)
	}
	got, err := db.GetSandbox(ctx, id)
	if err != nil || got.ActiveSnapshotID != id || len(got.Volumes) != 1 || got.Volumes[0] != sb.Volumes[0] {
		t.Fatalf("committed intent: %+v, %v", got, err)
	}
}
