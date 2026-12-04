package apiserver

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/store"
)

func TestSandboxListContinuesPastDeletedCursor(t *testing.T) {
	withMetadataStores(t, checkSandboxList)
}

func withMetadataStores(t *testing.T, check func(*testing.T, store.MetadataStore)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) { check(t, store.NewMemoryMetadataStore()) })
	t.Run("postgres", func(t *testing.T) {
		dsn := os.Getenv("KONTINUE_TEST_POSTGRES")
		if dsn == "" {
			t.Skip("set KONTINUE_TEST_POSTGRES to a disposable PostgreSQL database")
		}
		db, err := store.NewPostgresMetadataStore(context.Background(), dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(db.Close)
		if err := db.Migrate(context.Background()); err != nil {
			t.Fatal(err)
		}
		check(t, db)
	})
}

func checkSandboxList(t *testing.T, meta store.MetadataStore) {
	ctx := context.Background()
	prefix := rand.Text()
	s := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog(), TenantKeys: TenantKeys{sha256.Sum256([]byte("fixture-key")): prefix}})
	defer s.Close()
	for _, tc := range []struct {
		id, owner, tpl string
		state          store.SandboxState
	}{
		{"d", prefix, "tpl", store.SandboxStateRunning}, {"a", prefix, "tpl", store.SandboxStateRunning},
		{"c", prefix, "tpl", store.SandboxStateRunning}, {"b", prefix, "tpl", store.SandboxStateRunning},
		{"e", prefix, "different", store.SandboxStateRunning}, {"f", prefix, "tpl", store.SandboxStateSuspended},
		{"foreign", prefix + "second", "tpl", store.SandboxStateRunning},
	} {
		id := prefix + tc.id
		sb := &store.SandboxRecord{SandboxID: id, TenantID: tc.owner, State: tc.state, TemplateID: tc.tpl, AccessToken: "not-public"}
		if err := meta.CreateSandbox(ctx, sb); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteSandbox(ctx, id) })
	}
	page := func(query string) ([]sandboxResponse, string) {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/v1/sandboxes"+query, nil)
		r.Header.Set("Authorization", "Bearer fixture-key")
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		var p struct {
			Sandboxes  []sandboxResponse
			NextCursor string
		}
		if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil || w.Code != http.StatusOK || strings.Contains(w.Body.String(), "not-public") {
			t.Fatalf("unexpected listing status=%d err=%v", w.Code, err)
		}
		return p.Sandboxes, p.NextCursor
	}
	all, _ := page("")
	if len(all) != 6 {
		t.Fatalf("tenant list has %d rows", len(all))
	}
	const filter = "?state=RUNNING&templateId=tpl&limit=2"
	first, cursor := page(filter)
	if len(first) != 2 || first[0].SandboxID != prefix+"a" || first[1].SandboxID != prefix+"b" || cursor != prefix+"c" {
		t.Fatalf("unexpected first page or cursor %q", cursor)
	}
	if err := meta.DeleteSandbox(ctx, cursor); err != nil {
		t.Fatal(err)
	}
	b, err := meta.GetSandbox(ctx, prefix+"b")
	if err != nil {
		t.Fatal(err)
	}
	b.Metadata = map[string]string{"changed": "between pages"}
	if err := meta.SaveSandbox(ctx, b); err != nil {
		t.Fatal(err)
	}
	last, next := page(filter + "&cursor=" + url.QueryEscape(cursor))
	if len(last) != 1 || last[0].SandboxID != prefix+"d" || next != "" {
		t.Fatal("second page skipped a surviving sandbox or repeated an earlier row")
	}
}
