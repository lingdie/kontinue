package apiserver

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
)

func TestTenantRotationAcrossProjectedSecretUpdates(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "tenants.json")
	if err := os.Symlink("..data/tenants.json", path); err != nil {
		t.Fatal(err)
	}
	publish := func(data string) {
		t.Helper()
		d, err := os.MkdirTemp(root, "generation-")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(d, "tenants.json"), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(d, filepath.Join(root, "next")); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(filepath.Join(root, "next"), filepath.Join(root, "..data")); err != nil {
			t.Fatal(err)
		}
	}
	publish(`{"tenant-a":"old","tenant-b":"other"}`)
	file, err := OpenTenantKeys(path)
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{Meta: store.NewMemoryMetadataStore(), Catalog: store.NewMemoryRuntimeCatalog(), TenantKeyFile: file, Recorder: telemetry.NewFlightRecorder("api", 4)})
	defer s.Close()
	protected := s.tenantHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(tenantID(r.Context()))) }))
	check := func(handler http.Handler, path, token string, status int, body string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != status || (body != "" && w.Body.String() != body) {
			t.Errorf("got %d, wanted %d, body matches: %t", w.Code, status, w.Body.String() == body)
		}
	}
	check(protected, "/", "old", 200, "tenant-a")
	check(s.Handler(), protocol.PathDebugTraces, "", 404, "")
	publish(`{"tenant-a":["new","old"],"tenant-b":"other"}`)
	for _, value := range []string{"new", "old"} {
		check(protected, "/", value, 200, "tenant-a")
	}
	check(protected, "/", "other", 200, "tenant-b")
	publish(`{"tenant-a":"new","tenant-b":"other"}`)
	check(protected, "/", "old", 401, "")
	check(protected, "/", "new", 200, "tenant-a")
	for _, invalid := range []string{`{"tenant-b":["other","new"],"tenant-a":"new"}`, `{}`, `{"tenant-a":[]}`, `{"tenant-a":null}`, `broken`} {
		publish(invalid)
		check(protected, "/", "new", 503, "")
		check(protected, "/", "", 503, "")
		check(s.Handler(), "/readyz", "", 503, "unavailable\n")
	}
	publish(`{"tenant-a":"recovered"}`)
	check(protected, "/", "new", 401, "")
	check(protected, "/", "recovered", 200, "tenant-a")
	check(s.Handler(), "/readyz", "", 200, "ok")
}
