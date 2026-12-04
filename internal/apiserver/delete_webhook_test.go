package apiserver

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/kontinue-sh/kontinue/internal/store"
)

func TestDeleteReconciliationEnqueuesOnlyTheOwnerEvent(t *testing.T) {
	ctx := context.Background()
	meta := store.NewMemoryMetadataStore()
	api := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
	defer api.Close()
	sb := &store.SandboxRecord{SandboxID: "box", TenantID: "owner", State: store.SandboxStateDeleting, LifecycleID: "life", AccessToken: "fixture-private"}
	if err := meta.CreateSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	for _, owner := range []string{"owner", "other"} {
		if err := meta.CreateWebhook(ctx, &store.WebhookRecord{WebhookID: "wh-" + owner, TenantID: owner, Events: []string{"sandbox.*"}}); err != nil {
			t.Fatal(err)
		}
	}
	api.reconcileDelete(ctx, sb)
	api.reconcileDelete(ctx, sb)
	if err := api.DeleteSandbox(ctx, sb.SandboxID); err != nil {
		t.Fatal(err)
	}
	d, err := meta.ClaimWebhookDelivery(ctx, time.Minute)
	if err != nil || d == nil || d.WebhookID != "wh-owner" {
		t.Fatalf("missing owner delivery: %v, %v", d, err)
	}
	var event struct {
		ID, Type string
		Data     sandboxResponse
	}
	if err := json.Unmarshal(d.Payload, &event); err != nil || event.ID != d.EventID || event.Type != "sandbox.deleted" || event.Data.SandboxID != sb.SandboxID || bytes.Contains(d.Payload, []byte(sb.AccessToken)) {
		t.Fatal("incorrect deletion event")
	}
	if second, err := meta.ClaimWebhookDelivery(ctx, time.Minute); err != nil || second != nil {
		t.Fatalf("unexpected extra delivery: %v %v", second, err)
	}
}

func TestPostgresSandboxDeleteRollsBackWhenWebhookEnqueueFails(t *testing.T) {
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
	hook := "wh-" + id
	if err := db.CreateWebhook(ctx, &store.WebhookRecord{WebhookID: hook, TenantID: id, Events: []string{"sandbox.deleted"}}); err != nil {
		t.Fatal(err)
	}
	defer db.DeleteWebhook(ctx, hook)
	sb := &store.SandboxRecord{SandboxID: "delete-" + id, TenantID: id, State: store.SandboxStateDeleting, LifecycleID: "life"}
	if err := db.CreateSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	defer db.DeleteSandbox(ctx, sb.SandboxID)

	// PostgreSQL rejects this text value during the enqueue, after the row delete.
	bad := store.WebhookEvent{ID: "invalid\x00event", Type: "sandbox.deleted", Payload: []byte("{}")}
	if queued, err := db.DeleteSandboxWithEvent(ctx, sb.SandboxID, bad); err == nil || queued {
		t.Fatal("expected enqueue failure")
	}
	if _, err := db.GetSandbox(ctx, sb.SandboxID); err != nil {
		t.Fatalf("deletion was not rolled back: %v", err)
	}
	if found, err := db.HasSandboxDeleteReceipt(ctx, sb.SandboxID, id); err != nil || found {
		t.Fatal("failed enqueue committed the receipt")
	}
	api := NewServer(ServerConfig{Meta: db, Catalog: store.NewMemoryRuntimeCatalog()})
	defer api.Close()
	api.reconcileDelete(ctx, sb)
	api.reconcileDelete(ctx, sb)
	if _, err := db.GetSandbox(ctx, sb.SandboxID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("recovery did not delete sandbox: %v", err)
	}
	if found, err := db.HasSandboxDeleteReceipt(ctx, sb.SandboxID, id); err != nil || !found {
		t.Fatal("missing committed receipt")
	}
	var count int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM kt_webhook_deliveries WHERE webhook_id=$1`, hook).Scan(&count); err != nil || count != 1 {
		t.Fatalf("expected one durable delivery, count=%d err=%v", count, err)
	}
}
