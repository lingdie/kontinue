package storage_test

import (
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/storage"
)

func TestPrivateCASRequests(t *testing.T) {
	ctx := context.Background()
	var redirected atomic.Bool
	other := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirected.Store(true) }))
	defer other.Close()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=test-key/") || !strings.Contains(auth, "/test-region/s3/aws4_request") ||
			r.Header.Get("X-Amz-Security-Token") != "test-session" || r.Header.Get("X-Amz-Content-Sha256") != "UNSIGNED-PAYLOAD" {
			t.Error("request missing S3 signature or session credentials")
		}
		if r.URL.Path == "/bucket/redirect" {
			http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
			return
		}
		if r.URL.Path != "/bucket/a ?b+:@/c" || r.URL.RawQuery != "" || r.URL.EscapedPath() != "/bucket/a%20%3Fb%2B%3A%40/c" {
			t.Errorf("unexpected object path %q", r.URL)
		}
		if r.Method == "GET" {
			if r.Header.Get("Range") != "bytes=1-2" || !strings.Contains(auth, ";range;") {
				t.Error("byte range missing from S3 signature")
			}
			w.Header().Set("Content-Range", "bytes 1-2/4")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("bc"))
		}
	}))
	defer srv.Close()
	file := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	for key, val := range map[string]string{"AWS_ACCESS_KEY_ID": "test-key", "AWS_SECRET_ACCESS_KEY": "test-secret", "AWS_SESSION_TOKEN": "test-session", "CAS_S3_REGION": "test-region", "CAS_CA_FILE": file, "CAS_AUTH_TOKEN": ""} {
		t.Setenv(key, val)
	}
	b, err := storage.OpenBackend(ctx, srv.URL+"/bucket", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := b.PutBlob(ctx, "a ?b+:@/c", strings.NewReader("abcd"), 4); err != nil {
		t.Fatal(err)
	}
	if ok, err := b.HasBlob(ctx, "a ?b+:@/c"); err != nil || !ok {
		t.Fatalf("HEAD: %v %v", ok, err)
	}
	if got, err := b.GetBlobRange(ctx, "a ?b+:@/c", 1, 2); err != nil || string(got) != "bc" {
		t.Fatalf("range: %q %v", got, err)
	}
	if err := b.DeleteBlob(ctx, "a ?b+:@/c"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.GetBlob(ctx, "redirect"); err == nil || redirected.Load() {
		t.Fatalf("redirect followed: %v", err)
	}
}

func TestPrivateCASRejectsInvalidConfiguration(t *testing.T) {
	t.Setenv("CAS_S3_REGION", "test-region")
	t.Setenv("CAS_CA_FILE", "")
	t.Setenv("CAS_AUTH_TOKEN", "")
	for _, endpoint := range []string{"", "http://example.test/bucket", "https://key:private-value@example.test/bucket", "https://example.test/?secret=private-value"} {
		if _, err := storage.OpenBackend(context.Background(), endpoint, t.TempDir()); err == nil || strings.Contains(err.Error(), "private-value") {
			t.Fatalf("unexpected configuration error %v", err)
		}
	}
	t.Setenv("CAS_AUTH_TOKEN", "another-value")
	if _, err := storage.OpenBackend(context.Background(), "https://example.test/bucket", ""); err == nil {
		t.Fatal("accepted conflicting authentication")
	}
}

func TestProjectedSigningCredentialsRotateOnTheNextRequest(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "credentials.json")
	replace := func(doc string) {
		t.Helper()
		file := filepath.Join(dir, "next")
		if err := os.WriteFile(file, []byte(doc), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(file, path); err != nil {
			t.Fatal(err)
		}
	}
	replace(`{"AccessKeyId":"first","SecretAccessKey":"key-one","SessionToken":"session-one"}`)
	var calls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		key, session := "first", "session-one"
		if n > 1 {
			key, session = "other", "session-two"
		}
		if !strings.Contains(r.Header.Get("Authorization"), "Credential="+key+"/") || r.Header.Get("X-Amz-Security-Token") != session {
			t.Error("request used an unexpected signing identity")
		}
	}))
	defer srv.Close()
	ca := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CAS_CA_FILE", ca)
	t.Setenv("CAS_S3_REGION", "test-region")
	t.Setenv("CAS_S3_CREDENTIALS_FILE", path)
	t.Setenv("CAS_AUTH_TOKEN", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "unused")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "unused")
	b, err := storage.OpenBackend(t.Context(), srv.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	read := func(want bool) {
		t.Helper()
		ok, err := b.HasBlob(t.Context(), "canary")
		if ok != want || (err == nil) != want || (err != nil && strings.Contains(err.Error(), "private-value")) {
			t.Fatalf("unexpected signing outcome: %v, %v", ok, err)
		}
	}
	read(true)
	replace(`{"AccessKeyId":"other","SecretAccessKey":"key-two","SessionToken":"session-two"}`)
	read(true)
	for _, bad := range []string{`private-value`, `{"AccessKeyId":"private-value"}`, `{"AccessKeyId":"other","SecretAccessKey":"private-value","Expiration":"2000-01-01T00:00:00Z"}`, `{"Expiration":"private-value"}`} {
		replace(bad)
		read(false)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	read(false)
	replace(`{"AccessKeyId":"other","SecretAccessKey":"key-two","SessionToken":"session-two","Expiration":"2099-01-01T00:00:00Z"}`)
	read(true)
	if calls.Load() != 3 {
		t.Fatalf("unexpected number of transmitted requests %d", calls.Load())
	}
}
