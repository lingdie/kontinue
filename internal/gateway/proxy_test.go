package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"golang.org/x/net/websocket"
)

func TestSandboxPreviewDomain(t *testing.T) {
	g := NewGateway(Config{BaseDomain: "preview.example"})
	for _, tc := range []struct {
		host     string
		wantID   string
		wantPort int
	}{
		{"8000-build-17.preview.example", "build-17", 8000},
		{"443-build-17.PREVIEW.EXAMPLE.:8443", "build-17", 443},
		{"8000-build-17.another.example", "", protocol.DefaultKtdPort},
		{"8000-build-17.region.preview.example", "", protocol.DefaultKtdPort},
		{"8000-build-17", "", protocol.DefaultKtdPort},
		{"65536-build-17.preview.example", "", protocol.DefaultKtdPort},
		{"0-build-17.preview.example", "", protocol.DefaultKtdPort},
	} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Host = tc.host
		if id, port := g.resolveTarget(r); id != tc.wantID || port != tc.wantPort {
			t.Errorf("resolve %q = (%q, %d), want (%q, %d)", tc.host, id, port, tc.wantID, tc.wantPort)
		}
	}
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Host = "8000-build-17.preview.example"
	headersOnly := NewGateway(Config{})
	if id, _ := headersOnly.resolveTarget(r); id != "" {
		t.Fatal("preview resolved without a configured domain")
	}
	r.Header.Set(protocol.HeaderKontinueSandboxID, "sdk-guest")
	if id, port := headersOnly.resolveTarget(r); id != "sdk-guest" || port != protocol.DefaultKtdPort {
		t.Fatalf("explicit sandbox target = (%q, %d)", id, port)
	}
}

type failedAdmissionCatalog struct {
	store.RuntimeCatalog
	err error
}

func (c failedAdmissionCatalog) AdmitRoute(context.Context, string, string) (*protocol.RouteRecord, error) {
	return nil, c.err
}

type failedProxyTransport struct{ err error }

func (t failedProxyTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, t.err
}

func TestGatewayDependencyFailuresHideInternalDiagnostics(t *testing.T) {
	const token = "sandbox-token"
	const diagnostic = `request to "http://private-worker:49983" failed`
	internalErr := errors.New(diagnostic)
	for _, tc := range []struct {
		name, code, retryAfter string
		wantStatus             int
	}{
		{"admission unavailable", "sandbox_unavailable", "2", http.StatusServiceUnavailable},
		{"proxy transport failure", "sandbox_unreachable", "", http.StatusBadGateway},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := store.NewMemoryRuntimeCatalog()
			var routes store.RuntimeCatalog = catalog
			if tc.wantStatus == http.StatusServiceUnavailable {
				routes = failedAdmissionCatalog{RuntimeCatalog: catalog, err: internalErr}
			} else {
				publishTestRoute(t, catalog, protocol.RouteRecord{
					SandboxID: "box", ExecutionID: 1, PodIP: "127.0.0.1", AccessDigest: protocol.AccessDigest(token),
				})
			}
			gateway := NewGateway(Config{Catalog: routes})
			gateway.transport = failedProxyTransport{err: internalErr}
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Header.Set(protocol.HeaderKontinueSandboxID, "box")
			req.Header.Set(protocol.HeaderKontinueToken, token)
			w := httptest.NewRecorder()
			gateway.Handler().ServeHTTP(w, req)
			var body map[string]string
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != tc.wantStatus || body["code"] != tc.code || body["error"] == "" {
				t.Fatalf("unexpected error response: HTTP %d %s (decode error: %v)", w.Code, w.Body.String(), err)
			}
			if strings.Contains(w.Body.String(), "private-worker") || w.Header().Get("Retry-After") != tc.retryAfter {
				t.Fatalf("unexpected public error: %s headers=%v", w.Body.String(), w.Header())
			}
		})
	}
}

func TestGatewayDropsIdleConnectionCounters(t *testing.T) {
	gateway := NewGateway(Config{})
	counter := gateway.counterFor("box")
	counter.Add(1)

	gateway.releaseCounter("box", counter)

	if got := gateway.ActiveConnections("box"); got != 0 {
		t.Fatalf("idle connection counter remained active: %d", got)
	}
	gateway.inFlightMu.Lock()
	defer gateway.inFlightMu.Unlock()
	if _, ok := gateway.inFlight["box"]; ok {
		t.Fatal("idle connection counter was retained")
	}
}

func TestWebSocketSubprotocolCredentials(t *testing.T) {
	id := base64.RawURLEncoding.EncodeToString([]byte("box"))
	token := base64.RawURLEncoding.EncodeToString([]byte("sandbox-token"))
	req := httptest.NewRequest(http.MethodGet, "/v1/pty", nil)
	req.Header.Set("Sec-WebSocket-Protocol", "kontinue-auth."+id+"."+token+", kontinue")
	gotID, gotToken := websocketCredentials(req)
	if gotID != "box" || gotToken != "sandbox-token" {
		t.Fatalf("decoded credentials = %q %q", gotID, gotToken)
	}
}

func TestGatewayWebSocketSubprotocolEndToEnd(t *testing.T) {
	const sandboxID = "box"
	const token = "sandbox-token"
	backendHandler := websocket.Server{
		Handshake: func(config *websocket.Config, _ *http.Request) error {
			config.Protocol = []string{"kontinue"}
			return nil
		},
		Handler: websocket.Handler(func(conn *websocket.Conn) {
			if conn.Request().Header.Get(protocol.HeaderKontinueSandboxID) != sandboxID || conn.Request().Header.Get(protocol.HeaderKontinueToken) != token {
				t.Errorf("Gateway did not forward PTY credentials")
				return
			}
			_ = websocket.Message.Send(conn, []byte(`{"type":"ready","pid":1}`))
			var payload []byte
			if err := websocket.Message.Receive(conn, &payload); err == nil {
				_ = websocket.Message.Send(conn, append([]byte("echo:"), payload...))
			}
		}),
	}
	backend := httptest.NewServer(backendHandler)
	defer backend.Close()

	catalog := store.NewMemoryRuntimeCatalog()
	publishTestRoute(t, catalog, protocol.RouteRecord{SandboxID: sandboxID, ExecutionID: 1, PodIP: strings.TrimPrefix(backend.URL, "http://"), AccessDigest: protocol.AccessDigest(token)})
	gateway := httptest.NewServer(NewGateway(Config{Catalog: catalog}).Handler())
	defer gateway.Close()

	encodedID := base64.RawURLEncoding.EncodeToString([]byte(sandboxID))
	encodedToken := base64.RawURLEncoding.EncodeToString([]byte(token))
	wsURL := strings.Replace(gateway.URL, "http://", "ws://", 1) + "/v1/pty"
	config, err := websocket.NewConfig(wsURL, gateway.URL)
	if err != nil {
		t.Fatal(err)
	}
	config.Protocol = []string{"kontinue-auth." + encodedID + "." + encodedToken, "kontinue"}
	conn, err := websocket.DialConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var ready []byte
	if err := websocket.Message.Receive(conn, &ready); err != nil {
		t.Fatal(err)
	}
	if string(ready) != `{"type":"ready","pid":1}` {
		t.Fatalf("ready payload = %q", ready)
	}
	if err := websocket.Message.Send(conn, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	var echoed []byte
	if err := websocket.Message.Receive(conn, &echoed); err != nil {
		t.Fatal(err)
	}
	if string(echoed) != "echo:hello" {
		t.Fatalf("echo payload = %q", echoed)
	}
}

func publishTestRoute(t *testing.T, catalog store.RuntimeCatalog, route protocol.RouteRecord) {
	t.Helper()
	if err := catalog.ReportExecution(t.Context(), route, store.ExecutionReport{State: store.OwnerReady}); err != nil {
		t.Fatal(err)
	}
	if err := catalog.PublishRoute(t.Context(), route); err != nil {
		t.Fatal(err)
	}
}
