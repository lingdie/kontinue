package apiserver

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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
		request(http.MethodPost, "/tags", "team-key", 200)
		got, err := meta.GetTemplate(ctx, id)
		if err != nil || got.Tags["stable"] != tpl.GoldenSnapshotID {
			t.Fatalf("tag update result %v: %v", got, err)
		}
		request(http.MethodDelete, "", "team-key", 204)
	})
}
