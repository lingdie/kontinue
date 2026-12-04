package apiserver

import (
	"context"
	"crypto/rand"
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
