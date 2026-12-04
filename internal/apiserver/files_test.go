package apiserver

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/config"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestSignedFileURLBindsSandboxOperationPathAndExpiry(t *testing.T) {
	meta := store.NewMemoryMetadataStore()
	if err := meta.CreateSandbox(context.Background(), &store.SandboxRecord{
		SandboxID:   "box",
		TenantID:    localTenant,
		AccessToken: "sandbox-token",
		State:       store.SandboxStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog(), FileURLSecret: "test-secret"})
	ctx := context.WithValue(context.Background(), principalKey{}, principal{tenant: localTenant})
	issued, err := s.createSignedFileURL(ctx, "box", SignedFileURLRequest{Path: "/tmp/data.bin", Operation: "download", ExpiresInSeconds: 60})
	if err != nil {
		t.Fatal(err)
	}
	sbx, err := meta.GetSandbox(ctx, "box")
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, issued.URL, nil)
	operation, path, err := s.verifyFileURL(request, sbx)
	if err != nil || operation != "read" || path != "/tmp/data.bin" {
		t.Fatalf("verify signed URL = (%q, %q, %v)", operation, path, err)
	}

	request.URL.RawQuery = url.Values{
		"v":         []string{"2"},
		"path":      []string{"/tmp/other.bin"},
		"operation": []string{"read"},
		"expiresAt": []string{request.URL.Query().Get("expiresAt")},
		"signature": []string{request.URL.Query().Get("signature")},
	}.Encode()
	if _, _, err := s.verifyFileURL(request, sbx); err == nil {
		t.Fatal("expected path mutation to invalidate signature")
	}

	request.URL.RawQuery = url.Values{
		"v":         []string{"2"},
		"path":      []string{"/tmp/data.bin"},
		"operation": []string{"read"},
		"expiresAt": []string{strconv.FormatInt(time.Now().Unix()-1, 10)},
		"signature": []string{"invalid"},
	}.Encode()
	if _, _, err := s.verifyFileURL(request, sbx); err == nil {
		t.Fatal("expected expired URL to be rejected")
	}
}

func TestSignedFileUploadAcrossReplicasHoldsAdmissionAndRejectsReusedID(t *testing.T) {
	ctx := context.Background()
	meta, catalog := store.NewMemoryMetadataStore(), store.NewMemoryRuntimeCatalog()
	entered, release := make(chan struct{}, 1), make(chan struct{})
	guest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, err := io.ReadAll(r.Body)
		if err != nil || string(got) != "payload" || r.ContentLength != 7 || r.Header.Get(protocol.HeaderKontinueToken) != "first-token" {
			t.Errorf("unexpected guest upload: bytes=%d length=%d error=%v", len(got), r.ContentLength, err)
		}
		entered <- struct{}{}
		<-release
		w.WriteHeader(http.StatusNoContent)
	}))
	defer guest.Close()
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	sbx := &store.SandboxRecord{SandboxID: "fixture", TenantID: "first", State: store.SandboxStateRunning, AccessToken: "first-token", ExecutionID: 1,
		LifecycleID: "l1", CurrentSlotID: "slot", CurrentNodeID: "node", PodIP: strings.TrimPrefix(guest.URL, "http://")}
	if err := meta.CreateSandbox(ctx, sbx); err != nil {
		t.Fatal(err)
	}
	route := protocol.RouteRecord{SandboxID: sbx.SandboxID, ExecutionID: 1, SlotID: "slot", LifecycleID: "l1", NodeID: "node", PodIP: sbx.PodIP}
	if err := catalog.ReportExecution(ctx, route, store.ExecutionReport{State: store.OwnerReady}); err != nil {
		t.Fatal(err)
	}
	if err := catalog.PublishRoute(ctx, route); err != nil {
		t.Fatal(err)
	}
	cfg := ServerConfig{Meta: meta, Catalog: catalog, TenantKeys: TenantKeys{sha256.Sum256([]byte("tenant-key")): "first"}, FileURLSecret: "across-replicas"}
	issuer, transfer := NewServer(cfg), NewServer(cfg)
	defer issuer.Close()
	defer transfer.Close()
	r := httptest.NewRequest(http.MethodPost, "/v1/sandboxes/fixture/files/urls", strings.NewReader(`{"path":"/tmp/file","operation":"write"}`))
	r.Header.Set("Authorization", "Bearer tenant-key")
	w := httptest.NewRecorder()
	issuer.Handler().ServeHTTP(w, r)
	var link SignedFileURLResponse
	if err := json.NewDecoder(w.Body).Decode(&link); w.Code != http.StatusCreated || err != nil {
		t.Fatalf("issue: %d %v", w.Code, err)
	}
	upload := func() int {
		r := httptest.NewRequest(http.MethodPut, link.URL, strings.NewReader("payload"))
		r.ContentLength = -1 // Real guest images require a length on every upload.
		w := httptest.NewRecorder()
		transfer.Handler().ServeHTTP(w, r)
		return w.Code
	}
	done := make(chan int, 1)
	go func() { done <- upload() }()
	select {
	case <-entered:
	case status := <-done:
		t.Fatalf("upload stopped before guest: %d", status)
	case <-time.After(3 * time.Second):
		t.Fatal("upload did not reach guest")
	}
	if err := catalog.DrainRoute(ctx, route, sbx.PlacementWriter); !errors.Is(err, store.ErrTransitionLocked) {
		t.Fatalf("drain during transfer: %v", err)
	}
	unblock()
	if status := <-done; status != http.StatusNoContent {
		t.Fatalf("upload status %d", status)
	}
	if err := catalog.DrainRoute(ctx, route, sbx.PlacementWriter); err != nil {
		t.Fatalf("drain after upload: %v", err)
	}
	if err := meta.DeleteSandbox(ctx, sbx.SandboxID); err != nil {
		t.Fatal(err)
	}
	if err := meta.CreateSandbox(ctx, &store.SandboxRecord{SandboxID: sbx.SandboxID, TenantID: "second", AccessToken: "other-token", State: store.SandboxStateSuspended}); err != nil {
		t.Fatal(err)
	}
	if status := upload(); status != http.StatusUnauthorized {
		t.Fatalf("old URL against replacement: %d", status)
	}
}

func TestLegacySignedURLRequiresSandboxToPredateIssuanceWindow(t *testing.T) {
	s := NewServer(ServerConfig{Meta: store.NewMemoryMetadataStore(), Catalog: store.NewMemoryRuntimeCatalog(), FileURLSecret: "legacy"})
	defer s.Close()
	expiry := time.Now().Unix() + 60
	box := &store.SandboxRecord{SandboxID: "fixture", AccessToken: "token", CreatedAt: time.Now().Add(-2 * time.Hour)}
	query := url.Values{"operation": {"read"}, "path": {"/data"}, "expiresAt": {strconv.FormatInt(expiry, 10)},
		"signature": {base64.RawURLEncoding.EncodeToString(fileURLMAC([]byte("legacy"), box.SandboxID, "read", "/data", expiry, ""))}}
	r := httptest.NewRequest(http.MethodGet, "/v1/sandboxes/fixture/files?"+query.Encode(), nil)
	if _, _, err := s.verifyFileURL(r, box); err != nil {
		t.Fatal(err)
	}
	box.CreatedAt = time.Now()
	if _, _, err := s.verifyFileURL(r, box); !errors.Is(err, errCredential) {
		t.Fatalf("accepted ambiguous legacy URL: %v", err)
	}
}

func TestFileURLKeyRotationAcrossExistingLinks(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "keys.json")
	publish := func(content string) {
		t.Helper()
		tmp := filepath.Join(dir, "next")
		if err := os.WriteFile(tmp, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, path); err != nil {
			t.Fatal(err)
		}
	}
	publish(`["original"]`)
	file := config.NewSecretListFile(path)
	_, err := file.Get()
	if err != nil {
		t.Fatal(err)
	}
	meta := store.NewMemoryMetadataStore()
	box := &store.SandboxRecord{SandboxID: "box", TenantID: localTenant, AccessToken: "guest"}
	if err := meta.CreateSandbox(t.Context(), box); err != nil {
		t.Fatal(err)
	}
	legacy := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog(), FileURLSecret: "original"})
	defer legacy.Close()
	s := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog(), FileURLKeyFile: file, FileURLSecret: "unused"})
	defer s.Close()
	issue := func(server *Server) *http.Request {
		t.Helper()
		v, err := server.createSignedFileURL(t.Context(), "box", SignedFileURLRequest{Path: "/data", Operation: "read"})
		if err != nil {
			t.Fatal(err)
		}
		return httptest.NewRequest("GET", v.URL, nil)
	}
	check := func(link *http.Request, want error) {
		t.Helper()
		_, _, err := s.verifyFileURL(link, box)
		if !errors.Is(err, want) {
			t.Fatalf("verification error %v, expected %v", err, want)
		}
	}
	old := issue(legacy)
	check(old, nil)
	publish(`["original","replacement"]`)
	overlap := issue(s)
	if _, _, err := legacy.verifyFileURL(overlap, box); err != nil {
		t.Fatal("first key did not sign")
	}
	publish(`["replacement","original"]`)
	next := issue(s)
	check(old, nil)
	check(next, nil)
	if _, _, err := legacy.verifyFileURL(next, box); !errors.Is(err, errCredential) {
		t.Fatal("new link accepted by old key")
	}
	publish(`["replacement"]`)
	check(next, nil)
	check(old, errCredential)
	publish(`[]`)
	check(next, errFileKeysUnavailable)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, next)
	if w.Code != 503 {
		t.Fatalf("invalid projection HTTP %d", w.Code)
	}
	if _, err := s.createSignedFileURL(t.Context(), "box", SignedFileURLRequest{Path: "/data", Operation: "read"}); !errors.Is(err, errFileKeysUnavailable) {
		t.Fatal("issued link during invalid projection")
	}
	publish(`["replacement"]`)
	check(next, nil)
}
