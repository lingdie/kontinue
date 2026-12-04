package apiserver

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestTemplateMutationsShareTheBuildLock(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := context.Background()
		id := rand.Text()
		tpl := &store.TemplateRecord{TemplateID: id, TenantID: "team", GoldenSnapshotID: "golden-" + id, Phase: "Ready"}
		if err := meta.CreateTemplate(ctx, tpl); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteTemplate(ctx, id) })
		if err := meta.CreateSnapshot(ctx, &store.SnapshotRecord{SnapshotID: tpl.GoldenSnapshotID, TemplateID: id, TenantID: tpl.TenantID, Kind: protocol.SnapshotKindGoldenTemplate}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteSnapshot(ctx, tpl.GoldenSnapshotID) })
		s := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog(), TenantKeys: TenantKeys{sha256.Sum256([]byte("team-key")): "team", sha256.Sum256([]byte("other-key")): "other"}})
		defer s.Close()
		request := func(method, suffix, key string, want int) {
			t.Helper()
			r := httptest.NewRequest(method, "/v1/templates/"+id+suffix, strings.NewReader(`{"tag":"stable"}`))
			r.Header.Set("Authorization", "Bearer "+key)
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, r)
			if w.Code != want {
				t.Fatalf("%s %s returned %d, want %d", method, suffix, w.Code, want)
			}
		}
		unlock, err := s.lockTemplate(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		func() {
			defer unlock()
			request(http.MethodPost, "/tags", "team-key", 409)
			request(http.MethodDelete, "", "team-key", 409)
			request(http.MethodGet, "", "team-key", 200)
			request(http.MethodPost, "/tags", "other-key", 404)
			request(http.MethodDelete, "", "other-key", 404)
		}()
		request(http.MethodDelete, "/logs", "team-key", 405)
		request(http.MethodDelete, "/tags", "team-key", 405)
		request(http.MethodDelete, "/unknown", "team-key", 404)
		hook := &store.WebhookRecord{WebhookID: "wh-" + id, TenantID: "team", Events: []string{"template.*"}}
		if err := meta.CreateWebhook(ctx, hook); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteWebhook(ctx, hook.WebhookID) })
		rejected := *tpl
		rejected.Name = "uncommitted"
		if err := meta.UpdateTemplate(ctx, &rejected, func() (store.WebhookEvent, error) { return store.WebhookEvent{}, errors.New("unavailable") }); err == nil {
			t.Fatal("failed event encoding must abort the mutation")
		}
		request(http.MethodPost, "/tags", "team-key", 200)
		request(http.MethodPost, "/tags", "team-key", 200)
		got, err := meta.GetTemplate(ctx, id)
		if err != nil || got.Tags["stable"] != tpl.GoldenSnapshotID || got.Name != tpl.Name {
			t.Fatalf("tag update result %v: %v", got, err)
		}
		request(http.MethodDelete, "", "team-key", 204)
		request(http.MethodDelete, "", "team-key", 404)
		expected := map[string]any{"template.tag.updated": publicTemplate(got), "template.deleted": map[string]string{"templateId": id}}
		for range 2 {
			delivery, err := meta.ClaimWebhookDelivery(ctx, time.Minute)
			if err != nil || delivery == nil || delivery.WebhookID != hook.WebhookID {
				t.Fatalf("missing template delivery: %v", err)
			}
			var event struct {
				Type string
				Data json.RawMessage
			}
			if err := json.Unmarshal(delivery.Payload, &event); err != nil {
				t.Fatal(err)
			}
			want, ok := expected[event.Type]
			if !ok {
				t.Fatalf("unexpected event %s", event.Type)
			}
			raw, err := json.Marshal(want)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(event.Data, raw) {
				t.Fatalf("unexpected %s payload", event.Type)
			}
			delete(expected, event.Type)
		}
		if d, err := meta.ClaimWebhookDelivery(ctx, time.Minute); d != nil || err != nil {
			t.Fatal("duplicate template delivery")
		}
	})
}
