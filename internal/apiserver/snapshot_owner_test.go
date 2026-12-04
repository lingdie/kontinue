package apiserver

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestLegacySnapshotVisibilityRequiresItsOriginalSource(t *testing.T) {
	ctx := context.Background()
	meta := store.NewMemoryMetadataStore()
	api := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
	defer api.Close()
	tenant := func(owner string) context.Context {
		return context.WithValue(ctx, principalKey{}, principal{tenant: owner})
	}
	tpl := &store.TemplateRecord{TemplateID: "tpl", TenantID: "builder-owner", History: []store.TemplateBuildRecord{{SnapshotID: "golden"}}}
	if err := meta.CreateTemplate(ctx, tpl); err != nil {
		t.Fatal(err)
	}
	legacy := &store.SnapshotRecord{SnapshotID: "golden", Kind: protocol.SnapshotKindGoldenTemplate, TemplateID: tpl.TemplateID, TenantID: "stale"}
	if !api.snapshotVisible(tenant(tpl.TenantID), legacy) || api.snapshotVisible(tenant("stale"), legacy) {
		t.Fatal("unbound golden snapshot ignored the template build history")
	}
	if err := meta.DeleteTemplate(ctx, tpl.TemplateID); err != nil {
		t.Fatal(err)
	}
	if api.snapshotVisible(tenant("stale"), legacy) {
		t.Fatal("orphaned golden snapshot used an unverified owner")
	}
	sb := &store.SandboxRecord{SandboxID: "source", TenantID: "later"}
	if err := meta.CreateSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	legacy = &store.SnapshotRecord{SnapshotID: "snap", SourceSandboxID: sb.SandboxID, CreatedAt: sb.CreatedAt.Add(-time.Hour)}
	if api.snapshotVisible(tenant(sb.TenantID), legacy) {
		t.Fatal("reused source ID inherited a historical snapshot")
	}
}

func TestPostgresRepairsLegacyGoldenSnapshotOwner(t *testing.T) {
	dsn := os.Getenv("KONTINUE_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("set KONTINUE_TEST_POSTGRES to a disposable PostgreSQL database")
	}
	ctx := context.Background()
	db, err := store.NewPostgresMetadataStore(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	id := rand.Text()
	tpl := &store.TemplateRecord{TemplateID: "tpl-" + id, TenantID: "builder-owner", History: []store.TemplateBuildRecord{{SnapshotID: id}}}
	if err := db.CreateTemplate(ctx, tpl); err != nil {
		t.Fatal(err)
	}
	defer db.DeleteTemplate(ctx, tpl.TemplateID)
	if _, err := conn.Exec(ctx, `INSERT INTO kt_snapshots (snapshot_id,tenant_id,kind,template_id,base_image,manifest_uri,origin_node_id,fingerprint_json,created_at) VALUES ($1,'stale',$2,$3,'fixture','fixture','fixture','{}',now())`, id, string(protocol.SnapshotKindGoldenTemplate), tpl.TemplateID); err != nil {
		t.Fatal(err)
	}
	defer db.DeleteSnapshot(ctx, id)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteTemplate(ctx, tpl.TemplateID); err != nil {
		t.Fatal(err)
	}
	snap, err := db.GetSnapshot(ctx, id)
	if err != nil || !snap.OwnerBound || snap.TenantID != tpl.TenantID {
		t.Fatalf("missing durable template owner after migration: %v %v", snap, err)
	}
}

func TestSnapshotRestoreUsesCapturedTierWithoutOriginalTemplate(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := context.WithValue(t.Context(), principalKey{}, principal{tenant: "original"})
		server := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
		defer server.Close()
		id := randHex(8)
		create := func(name, snapshot, override, want string) {
			t.Helper()
			boxID := name + "-" + id
			_, err := server.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: boxID, Tier: override, SnapshotID: snapshot})
			if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
				t.Fatalf("restore %s: %v", name, err)
			}
			t.Cleanup(func() { _ = meta.DeleteSandbox(t.Context(), boxID) })
			sb, err := meta.GetSandbox(ctx, boxID)
			if err != nil {
				t.Fatal(err)
			}
			if sb.Tier != want || sb.TemplateID != id || sb.ActiveSnapshotID != snapshot {
				t.Fatalf("restore %s selected tier %q, template %q and snapshot %q", name, sb.Tier, sb.TemplateID, sb.ActiveSnapshotID)
			}
		}
		snap := &store.SnapshotRecord{SnapshotID: "golden-" + id, Kind: protocol.SnapshotKindGoldenTemplate, TemplateID: id, TenantID: "original", BaseImage: "source-image", CarrierTier: "large"}
		if err := meta.CreateSnapshot(ctx, snap); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteSnapshot(t.Context(), snap.SnapshotID) })
		create("golden", snap.SnapshotID, "", "large")
		create("override", snap.SnapshotID, "custom", "custom")
		tpl := &store.TemplateRecord{TemplateID: id, TenantID: "original", BaseImage: "image", Tier: "legacy", Phase: "Ready"}
		if err := meta.CreateTemplate(ctx, tpl); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteTemplate(t.Context(), id) })
		legacy := &store.SnapshotRecord{SnapshotID: "persistent-" + id, Kind: protocol.SnapshotKindPersistent, TemplateID: id, TenantID: "original", BaseImage: "legacy-image"}
		if err := meta.CreateSnapshot(ctx, legacy); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteSnapshot(t.Context(), legacy.SnapshotID) })
		create("existing", legacy.SnapshotID, "", "legacy")
		if err := meta.DeleteTemplate(ctx, id); err != nil {
			t.Fatal(err)
		}
		create("deleted", legacy.SnapshotID, "", protocol.DefaultCarrierTier)
		tpl.TenantID, tpl.Tier = "different", "private"
		if err := meta.CreateTemplate(ctx, tpl); err != nil {
			t.Fatal(err)
		}
		create("replaced", legacy.SnapshotID, "", protocol.DefaultCarrierTier)
		other := context.WithValue(ctx, principalKey{}, principal{tenant: "different"})
		_, err := server.CreateSandbox(other, CreateSandboxRequest{SandboxID: "other-" + id, SnapshotID: snap.SnapshotID})
		if !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("replacement template owner accessed snapshot: %v", err)
		}
	})
}
