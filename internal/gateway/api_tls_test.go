package gateway

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestGatewayActionsUseConfiguredAPITrust(t *testing.T) {
	var redirected atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirected.Store(true) }))
	defer target.Close()
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/gateway/sandboxes/box/resume" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer api.Close()
	ca := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: api.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	clientTLS, err := APIServerTLS(api.URL, ca)
	if err != nil {
		t.Fatal(err)
	}
	g := NewGateway(Config{APIServerURL: api.URL, APIServerTLS: clientTLS})
	if err := g.gatewayAction(t.Context(), "box", "fixture", "resume"); err != nil {
		t.Fatal(err)
	}
	if err := g.gatewayAction(t.Context(), "box", "fixture", "authorize"); err == nil || redirected.Load() {
		t.Fatal("followed API action redirect")
	}
	if err := NewGateway(Config{APIServerURL: api.URL}).gatewayAction(t.Context(), "box", "fixture", "resume"); err == nil {
		t.Fatal("trusted a server outside configured roots")
	}
	if _, err := APIServerTLS(target.URL, ca); err == nil {
		t.Fatal("accepted a plaintext endpoint with a configured CA")
	}
}
