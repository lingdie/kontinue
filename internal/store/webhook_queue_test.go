package store_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
)

func TestWebhookQueueRecovery(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		m := store.NewMemoryMetadataStore()
		checkWebhookQueue(t, m, m)
	})
	t.Run("postgres", func(t *testing.T) {
		dsn := os.Getenv("KONTINUE_TEST_POSTGRES")
		if dsn == "" {
			t.Skip("set KONTINUE_TEST_POSTGRES to a disposable PostgreSQL database")
		}
		open := func() *store.PostgresMetadataStore {
			db, err := store.NewPostgresMetadataStore(context.Background(), dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(db.Close)
			return db
		}
		writer, replacement := open(), open()
		if err := writer.Migrate(context.Background()); err != nil {
			t.Fatal(err)
		}
		checkWebhookQueue(t, writer, replacement)
	})
}

func checkWebhookQueue(t *testing.T, writer, replacement store.MetadataStore) {
	t.Helper()
	ctx := context.Background()
	for _, hook := range []store.WebhookRecord{
		{WebhookID: "queue-match", TenantID: "queue-one", Events: []string{"template.build.*"}, Secret: "test-secret", URL: "https://example.test/events"},
		{WebhookID: "queue-other-tenant", TenantID: "queue-two", Events: []string{"*"}},
		{WebhookID: "queue-other-event", TenantID: "queue-one", Events: []string{"template.buil.*", "sandbox.created"}},
	} {
		if err := writer.CreateWebhook(ctx, &hook); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = writer.DeleteWebhook(ctx, hook.WebhookID) })
	}
	payload := []byte(`{"id":"test-event","data":{}}`)
	added, err := writer.EnqueueWebhookEvent(ctx, "queue-one", "test-event", "template.build.created", payload)
	if err != nil || !added {
		t.Fatalf("enqueue: added=%v err=%v", added, err)
	}
	claim := func(db store.MetadataStore, lease time.Duration) *store.WebhookDelivery {
		d, err := db.ClaimWebhookDelivery(ctx, lease)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	claimWhenDue := func(db store.MetadataStore) *store.WebhookDelivery {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if d := claim(db, time.Minute); d != nil {
				return d
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatal("expected delivery did not become due")
		return nil
	}
	first := claim(writer, time.Microsecond)
	if first == nil || first.WebhookID != "queue-match" || first.Failures != 0 {
		t.Fatalf("initial claim: %+v", first)
	}
	// The first process disappears after claiming. Another replica must get
	// the same bytes and a new generation, even if the first later responds.
	second := claimWhenDue(replacement)
	if second == nil || second.Generation <= first.Generation || second.EventID != first.EventID || string(second.Payload) != string(payload) || second.Secret != "test-secret" {
		t.Fatalf("replacement claim: %+v", second)
	}
	if got := claim(writer, time.Minute); got != nil {
		t.Fatalf("unexpected concurrent or unmatched delivery: %+v", got)
	}
	if err := writer.SettleWebhookDelivery(ctx, first, 0); err != nil {
		t.Fatal(err)
	}
	if err := replacement.SettleWebhookDelivery(ctx, second, time.Microsecond); err != nil {
		t.Fatal(err)
	}
	third := claimWhenDue(writer)
	if third == nil || third.Failures != 1 || third.Generation <= second.Generation {
		t.Fatalf("retry: %+v", third)
	}
	if err := writer.SettleWebhookDelivery(ctx, third, 0); err != nil {
		t.Fatal(err)
	}
	if got := claim(replacement, time.Minute); got != nil {
		t.Fatalf("acknowledged delivery was reclaimed: %+v", got)
	}
	if _, err := writer.EnqueueWebhookEvent(ctx, "queue-one", "next", "template.build.finished", payload); err != nil {
		t.Fatal(err)
	}
	if err := writer.DeleteWebhook(ctx, "queue-match"); err != nil {
		t.Fatal(err)
	}
	if got := claim(replacement, time.Minute); got != nil {
		t.Fatal("unsubscribed delivery remained queued")
	}
}
