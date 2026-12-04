package apiserver

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
)

func TestKubeletCheckpointVerifiesServingCAAndRotatedBearer(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.Method != http.MethodPost || r.URL.Path != "/checkpoint/ns/pod/sandbox" || r.URL.Query().Get("timeout") != "60" || r.Header.Get("Authorization") != "Bearer token-"+strconv.Itoa(int(n)) {
			t.Error("unexpected checkpoint request or token")
		}
		w.Write([]byte(`{"items":["checkpoint.tar"]}`))
	}))
	defer server.Close()
	host, p, err := net.SplitHostPort(server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	port, _ := strconv.Atoi(p)
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	verified, err := NewHTTPSKubeletClient("", ca, false)
	if err != nil {
		t.Fatal(err)
	}
	verified.tokenPath = filepath.Join(dir, "token")
	for i := 1; i <= 2; i++ {
		if err := os.WriteFile(verified.tokenPath, []byte("token-"+strconv.Itoa(i)+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		items, err := verified.CheckpointContainer(context.Background(), host, port, "ns", "pod", "sandbox", 60)
		if err != nil || len(items) != 1 || items[0] != "checkpoint.tar" {
			t.Fatalf("trusted checkpoint: %v, %v", items, err)
		}
	}
	direct, err := NewHTTPSKubeletClient("different", "", false)
	if err != nil {
		t.Fatal(err)
	}
	_, err = direct.CheckpointContainer(context.Background(), host, port, "ns", "pod", "sandbox", 60)
	var unknown x509.UnknownAuthorityError
	if !errors.As(err, &unknown) || calls.Load() != 2 {
		t.Fatalf("untrusted certificate was not rejected during handshake: %v", err)
	}
	if _, err := NewHTTPSKubeletClient("", ca, true); err == nil {
		t.Fatal("accepted contradictory TLS flags")
	}
	if _, err := NewHTTPSKubeletClient("", filepath.Join(dir, "absent"), false); err == nil {
		t.Fatal("ignored missing explicit CA file")
	}
}
