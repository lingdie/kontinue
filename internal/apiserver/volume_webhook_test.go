package apiserver

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/kontinue-sh/kontinue/internal/store"
)

func TestVolumeAPICommitsMatchingWebhookWithMutation(t *testing.T) {
	t.Run("memory", func(t *testing.T) { checkVolumeEvents(t, store.NewMemoryMetadataStore(), nil) })
	t.Run("postgres", func(t *testing.T) {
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
		constraint := "volume_probe_" + randHex(6)
		drop := "ALTER TABLE kt_webhook_deliveries DROP CONSTRAINT IF EXISTS " + constraint
		defer conn.Exec(ctx, drop)
		checkVolumeEvents(t, db, func(hook string, reject bool) {
			t.Helper()
			sql := drop
			if reject {
				// hook is a hex fixture ID generated below. Reject only this subscription.
				sql = "ALTER TABLE kt_webhook_deliveries ADD CONSTRAINT " + constraint + " CHECK (webhook_id <> '" + hook + "') NOT VALID"
			}
			if _, err := conn.Exec(ctx, sql); err != nil {
				t.Fatal(err)
			}
		})
	})
}

func checkVolumeEvents(t *testing.T, meta store.MetadataStore, reject func(string, bool)) {
	t.Helper()
	ctx := context.Background()
	hook := randHex(12)
	volID := "vol-" + randHex(8)
	for _, h := range []store.WebhookRecord{
		{WebhookID: hook, TenantID: localTenant, Events: []string{"volume.*"}},
		{WebhookID: hook + "-other", TenantID: "other", Events: []string{"*"}},
	} {
		if err := meta.CreateWebhook(ctx, &h); err != nil {
			t.Fatal(err)
		}
		defer meta.DeleteWebhook(ctx, h.WebhookID)
	}
	api := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
	defer api.Close()
	path := "/v1/volumes"
	call := func(method, url string, want int) []byte {
		t.Helper()
		r := httptest.NewRequest(method, url, strings.NewReader(`{"volumeId":"`+volID+`","name":"test"}`))
		w := httptest.NewRecorder()
		api.Handler().ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s returned %d, want %d", method, url, w.Code, want)
		}
		return w.Body.Bytes()
	}
	if reject != nil {
		reject(hook, true)
		call("POST", path, 500)
		call("GET", path+"/"+volID, 404)
		reject(hook, false)
	}
	var created store.VolumeRecord
	if err := json.Unmarshal(call("POST", path, 201), &created); err != nil {
		t.Fatal(err)
	}
	call("POST", path, 409)
	if reject != nil {
		reject(hook, true)
		call("DELETE", path+"/"+volID, 500)
		call("GET", path+"/"+volID, 200)
		reject(hook, false)
	}
	call("DELETE", path+"/"+volID, 204)
	call("DELETE", path+"/"+volID, 404)
	if _, err := meta.GetVolume(ctx, volID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("volume still present: %v", err)
	}
	seen := make(map[string]bool)
	for range 2 {
		d, err := meta.ClaimWebhookDelivery(ctx, time.Minute)
		if err != nil || d == nil || d.WebhookID != hook {
			t.Fatalf("expected owner's delivery, error %v", err)
		}
		var event struct {
			ID, Type string
			Data     json.RawMessage
		}
		if err := json.Unmarshal(d.Payload, &event); err != nil || event.ID != d.EventID || seen[event.Type] {
			t.Fatal("unexpected or duplicate volume event")
		}
		seen[event.Type] = true
		switch event.Type {
		case "volume.created":
			var v store.VolumeRecord
			if err := json.Unmarshal(event.Data, &v); err != nil || v.VolumeID != volID || v.Name != created.Name || v.CreatedAt.IsZero() || v.CreatedAt != created.CreatedAt || v.UpdatedAt != created.UpdatedAt {
				t.Fatal("creation event differs from committed volume")
			}
		case "volume.deleted":
			var data map[string]string
			if err := json.Unmarshal(event.Data, &data); err != nil || len(data) != 1 || data["volumeId"] != volID {
				t.Fatal("invalid deletion event")
			}
		default:
			t.Fatalf("unexpected event %s", event.Type)
		}
	}
	if d, err := meta.ClaimWebhookDelivery(ctx, time.Minute); err != nil || d != nil {
		t.Fatal("unexpected additional delivery")
	}
}
