package store

import (
	"crypto/rand"
	"os"
	"strings"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestRetiredSnapshots(t *testing.T) {
	t.Run("memory", func(t *testing.T) { checkSnapshotRetirement(t, NewMemoryMetadataStore()) })
	t.Run("postgres", func(t *testing.T) {
		dsn := os.Getenv("KONTINUE_TEST_POSTGRES")
		if dsn == "" {
			t.Skip("requires disposable PostgreSQL")
		}
		db, err := NewPostgresMetadataStore(t.Context(), dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if err := db.Initialize(t.Context()); err != nil {
			t.Fatal(err)
		}
		checkSnapshotRetirement(t, db)
	})
}

func checkSnapshotRetirement(t *testing.T, db MetadataStore) {
	ctx := t.Context()
	id := "retire-" + rand.Text()
	c := SnapshotCapture{SnapshotID: id, TenantID: "owner", SourceID: "builder-" + id, ExecutionID: 1, LifecycleID: id, SlotID: id, Kind: protocol.SnapshotKindGoldenTemplate}
	check := func(retired bool) {
		t.Helper()
		got, err := db.RetiredSnapshots(ctx, []string{id, "unknown-" + id})
		if err != nil || (!retired && len(got) != 0) || (retired && (len(got) != 1 || got[0] != id)) {
			t.Fatalf("retired=%t, result=%v err=%v", retired, got, err)
		}
	}
	check(false)
	if _, err := db.ClaimSnapshot(ctx, c); err != nil {
		t.Fatal(err)
	}
	check(false)
	snap := &SnapshotRecord{SnapshotID: id, TemplateID: id, SourceSandboxID: c.SourceID, TenantID: c.TenantID, SourceExecutionID: 1, Kind: c.Kind, CarrierTier: "default", ManifestDigest: strings.Repeat("a", 64)}
	if err := db.PublishSnapshot(ctx, c, snap, nil); err != nil {
		t.Fatal(err)
	}
	check(false)
	if err := db.MarkSnapshotSuperseded(ctx, id); err != nil {
		t.Fatal(err)
	}
	check(false)
	if err := db.DeleteSnapshot(ctx, id); err != nil {
		t.Fatal(err)
	}
	check(true)
	if published, err := db.ClaimSnapshot(ctx, c); err != nil || !published {
		t.Fatal("name can be reused after retirement", err)
	}
	check(true)
}
