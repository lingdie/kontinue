package apiserver

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/store"
)

func TestSandboxDeletionRetriesAcrossAPIReplacement(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := context.Background()
		id := "del-" + rand.Text()
		cfg := ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog(), TenantKeys: TenantKeys{
			sha256.Sum256([]byte("owner")): id + "-a", sha256.Sum256([]byte("other")): id + "-b",
			sha256.Sum256([]byte("outsider")): id + "-c",
		}}
		api := NewServer(cfg)
		defer func() { api.Close() }()
		request := func(method, tenant string, want int) {
			t.Helper()
			req := httptest.NewRequest(method, "/v1/sandboxes/"+id, nil)
			req.Header.Set("Authorization", "Bearer "+tenant)
			resp := httptest.NewRecorder()
			api.Handler().ServeHTTP(resp, req)
			if resp.Code != want {
				t.Fatalf("%s by %s returned %d, want %d", method, tenant, resp.Code, want)
			}
		}
		create := func(tenant string, state store.SandboxState) *store.SandboxRecord {
			t.Helper()
			sb := &store.SandboxRecord{SandboxID: id, TenantID: id + tenant, State: state, LifecycleID: rand.Text()}
			if err := meta.CreateSandbox(ctx, sb); err != nil {
				t.Fatal(err)
			}
			return sb
		}
		t.Cleanup(func() { _ = meta.DeleteSandbox(ctx, id) })
		request(http.MethodDelete, "owner", 404)
		create("-a", store.SandboxStateSuspended)
		request(http.MethodDelete, "outsider", 404)
		request(http.MethodDelete, "owner", 204)
		api.Close()
		api = NewServer(cfg)
		request(http.MethodGet, "owner", 404)
		request(http.MethodDelete, "owner", 204)
		request(http.MethodDelete, "other", 404)
		replacement := create("-b", store.SandboxStateDeleting)
		request(http.MethodDelete, "owner", 204)
		request(http.MethodGet, "other", 200)
		unlock, ok, err := meta.TryLeader(ctx, "sandbox/"+id)
		if err != nil || !ok {
			t.Fatalf("hold lifecycle lock: %v", err)
		}
		func() {
			defer unlock()
			request(http.MethodDelete, "outsider", 404)
			request(http.MethodDelete, "owner", 204)
			request(http.MethodDelete, "other", 409)
		}()
		api.reconcileDelete(ctx, replacement)
		request(http.MethodGet, "other", 404)
		request(http.MethodDelete, "other", 204)
		request(http.MethodDelete, "outsider", 404)
	})
}
