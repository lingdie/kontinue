package gateway

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kontinue-sh/kontinue/internal/health"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/singleflight"
)

type Config struct {
	TraceCredentials telemetry.OperatorCredentials
	Catalog          store.RuntimeCatalog
	APIServerURL     string
	APIServerTLS     *tls.Config
	BaseDomain       string
	Recorder         *telemetry.FlightRecorder
}

// Gateway is Kontinue's stateless edge reverse proxy:
// - Routes https://<port>-<sandbox-id>.<domain> and X-Kontinue-Sandbox-ID traffic directly to PodIP via Redis;
// - Blocks /internal/* control paths unconditionally;
// - Tracks active connections and debounces kt:active_at:{id} heartbeats;
// - Transparently wakes SUSPENDED sandboxes via singleflight.Group auto-resume.
type Gateway struct {
	cfg        Config
	httpClient *http.Client
	transport  http.RoundTripper
	resumeSF   singleflight.Group

	inFlightMu sync.Mutex
	inFlight   map[string]*atomic.Int64
}

func NewGateway(cfg Config) *Gateway {
	baseTr := &http.Transport{
		MaxIdleConns:        512,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     60 * time.Second,
	}
	apiTransport := baseTr.Clone()
	apiTransport.TLSClientConfig = cfg.APIServerTLS
	return &Gateway{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout:       45 * time.Second,
			Transport:     telemetry.NewTracingTransport("kontinue-gateway", apiTransport),
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		transport: telemetry.NewTracingTransport("kontinue-gateway", baseTr),
		inFlight:  make(map[string]*atomic.Int64),
	}
}

func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", health.Readiness(g.cfg.Catalog.Ping))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc(protocol.PathDebugTraces, g.cfg.TraceCredentials.Handler(g.cfg.Recorder))
	mux.HandleFunc("/", g.handleProxy)
	return telemetry.HTTPMiddleware("kontinue-gateway", mux)
}

func (g *Gateway) ActiveConnections(sandboxID string) int64 {
	g.inFlightMu.Lock()
	c := g.inFlight[sandboxID]
	g.inFlightMu.Unlock()
	if c == nil {
		return 0
	}
	return c.Load()
}

func (g *Gateway) handleProxy(w http.ResponseWriter, r *http.Request) {
	if sandboxID, token := websocketCredentials(r); sandboxID != "" {
		if r.Header.Get(protocol.HeaderKontinueSandboxID) == "" {
			r.Header.Set(protocol.HeaderKontinueSandboxID, sandboxID)
		}
		if r.Header.Get(protocol.HeaderKontinueToken) == "" {
			r.Header.Set(protocol.HeaderKontinueToken, token)
		}
	}
	sandboxID, targetPort := g.resolveTarget(r)
	// Check the effective upstream path after removing the local preview prefix.
	if protocol.IsInternalControlPath(r.URL.Path) || protocol.IsInternalControlPath(path.Clean(r.URL.Path)) {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	if sandboxID == "" {
		http.Error(w, `{"error":"missing sandbox identifier in Host or X-Kontinue-Sandbox-ID"}`, http.StatusBadRequest)
		return
	}

	token := r.Header.Get(protocol.HeaderKontinueToken)
	if token == "" {
		http.Error(w, "sandbox credential required", http.StatusUnauthorized)
		return
	}
	ctx := r.Context()
	requestID := rand.Text()
	route, err := g.cfg.Catalog.AdmitRoute(ctx, sandboxID, requestID)
	if errors.Is(err, store.ErrNotFound) {
		// Auto-Resume path: coalesce concurrent requests for this suspended sandbox into ONE wakeup flight.
		if err = g.autoResumeSingleflight(ctx, sandboxID, token); err == nil {
			route, err = g.cfg.Catalog.AdmitRoute(ctx, sandboxID, requestID)
		}
	}
	if err == nil {
		if route.AccessDigest == "" {
			// Routes published by earlier workers require a metadata lookup.
			err = g.gatewayAction(ctx, sandboxID, token, "authorize")
		} else if subtle.ConstantTimeCompare([]byte(route.AccessDigest), []byte(protocol.AccessDigest(token))) != 1 {
			err = errAccessDenied
		}
		if err != nil {
			_ = g.cfg.Catalog.FinishAdmission(ctx, sandboxID, requestID, time.Time{})
		}
	}
	if errors.Is(err, errAccessDenied) {
		http.Error(w, "invalid sandbox credential", http.StatusUnauthorized)
		return
	}
	if err != nil {
		w.Header().Set("Retry-After", "2")
		writeUpstreamError(w, r, http.StatusServiceUnavailable, "sandbox_unavailable", "sandbox is temporarily unavailable", err)
		return
	}

	counter := g.counterFor(sandboxID)
	counter.Add(1)
	ctx, finish := store.TrackAdmission(ctx, g.cfg.Catalog, sandboxID, requestID)
	defer finish()
	defer g.releaseCounter(sandboxID, counter)

	upstreamAddr := formatTargetHostPort(route.PodIP, targetPort)
	targetURL, err := url.Parse("http://" + upstreamAddr)
	if err != nil {
		http.Error(w, `{"error":"invalid upstream endpoint"}`, http.StatusBadGateway)
		return
	}

	proxy := &httputil.ReverseProxy{
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetXForwarded()
			outReq := req.Out
			outReq.URL.Scheme = targetURL.Scheme
			outReq.URL.Host = targetURL.Host
			outReq.Host = targetURL.Host
			if targetPort != protocol.DefaultKtdPort {
				outReq.Header.Del(protocol.HeaderKontinueToken)
			}
		},
		Transport: g.transport,
		ErrorHandler: func(rw http.ResponseWriter, req *http.Request, pErr error) {
			writeUpstreamError(rw, req, http.StatusBadGateway, "sandbox_unreachable", "sandbox could not be reached", pErr)
		},
	}
	proxy.ServeHTTP(w, r.WithContext(ctx))
}

func writeUpstreamError(w http.ResponseWriter, r *http.Request, statusCode int, code, message string, err error) {
	slog.Warn("sandbox proxy failed", "trace_id", telemetry.TraceIDFromContext(r.Context()), "status", statusCode, "code", code, "error", err)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "error": message})
}

func (g *Gateway) autoResumeSingleflight(callerCtx context.Context, sandboxID, token string) error {
	ctx, span := telemetry.StartSpan(callerCtx, "kontinue-gateway", "gateway.auto_resume_singleflight",
		attribute.String(telemetry.AttrSandboxID, sandboxID),
	)
	var retErr error
	defer func() { telemetry.EndSpan(span, retErr) }()

	_, err, shared := g.resumeSF.Do(sandboxID+"/"+protocol.AccessDigest(token), func() (any, error) {
		// Detach from a single impatient caller cancellation so sibling callers in the flight still succeed.
		detachedCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()

		return nil, g.gatewayAction(detachedCtx, sandboxID, token, "resume")
	})
	span.SetAttributes(attribute.Bool("singleflight.shared", shared))
	retErr = err
	return err
}

var errAccessDenied = errors.New("invalid sandbox credential")

func (g *Gateway) gatewayAction(ctx context.Context, id, token, action string) error {
	endpoint := fmt.Sprintf("%s/internal/gateway/sandboxes/%s/%s", strings.TrimRight(g.cfg.APIServerURL, "/"), url.PathEscape(id), action)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set(protocol.HeaderKontinueToken, token)
	resp, err := g.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusNotFound {
		return errAccessDenied
	}
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("sandbox %s returned status %d", action, resp.StatusCode)
	}
	return nil
}

func (g *Gateway) resolveTarget(r *http.Request) (sandboxID string, port int) {
	port = protocol.DefaultKtdPort
	if hdrID := r.Header.Get(protocol.HeaderKontinueSandboxID); hdrID != "" {
		return hdrID, port
	}
	host := r.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	// Local SDK URLs encode the target in the first path component
	// because loopback addresses cannot use the preview subdomain.
	if strings.EqualFold(host, "localhost") || host == "127.0.0.1" {
		label, rest, _ := strings.Cut(strings.TrimPrefix(r.URL.EscapedPath(), "/"), "/")
		decoded, err := url.PathUnescape(label)
		if err != nil || strings.Contains(decoded, "/") {
			return "", port
		}
		id, p := parsePreviewLabel(decoded)
		if id != "" {
			raw := "/" + rest
			decodedPath, err := url.PathUnescape(raw)
			if err != nil {
				return "", port
			}
			r.URL.Path, r.URL.RawPath = decodedPath, raw
		}
		return id, p
	}
	label, domain, found := strings.Cut(strings.TrimSuffix(host, "."), ".")
	if !found || domain == "" || !strings.EqualFold(domain, strings.TrimSuffix(g.cfg.BaseDomain, ".")) {
		return "", port
	}
	return parsePreviewLabel(label)
}

func parsePreviewLabel(label string) (string, int) {
	portLabel, id, found := strings.Cut(label, "-")
	if found && id != "" {
		if p, err := strconv.ParseUint(portLabel, 10, 16); err == nil && p > 0 {
			return id, int(p)
		}
	}
	return "", protocol.DefaultKtdPort
}

// websocketCredentials allows browser WebSocket clients to authenticate without
// custom headers. The client offers a fixed "kontinue" subprotocol plus an
// auth subprotocol carrying base64url-encoded sandbox ID and access token.
func websocketCredentials(r *http.Request) (sandboxID, token string) {
	for _, offered := range strings.Split(r.Header.Get("Sec-WebSocket-Protocol"), ",") {
		parts := strings.Split(strings.TrimSpace(offered), ".")
		if len(parts) != 3 || parts[0] != "kontinue-auth" {
			continue
		}
		id, idErr := base64.RawURLEncoding.DecodeString(parts[1])
		access, accessErr := base64.RawURLEncoding.DecodeString(parts[2])
		if idErr == nil && accessErr == nil {
			return string(id), string(access)
		}
	}
	return "", ""
}

func (g *Gateway) counterFor(sandboxID string) *atomic.Int64 {
	g.inFlightMu.Lock()
	defer g.inFlightMu.Unlock()
	c, ok := g.inFlight[sandboxID]
	if !ok {
		c = new(atomic.Int64)
		g.inFlight[sandboxID] = c
	}
	return c
}

func (g *Gateway) releaseCounter(sandboxID string, counter *atomic.Int64) {
	if counter.Add(-1) != 0 {
		return
	}
	g.inFlightMu.Lock()
	defer g.inFlightMu.Unlock()
	if current := g.inFlight[sandboxID]; current == counter && current.Load() == 0 {
		delete(g.inFlight, sandboxID)
	}
}

func formatTargetHostPort(podIPOrEndpoint string, targetPort int) string {
	if strings.Contains(podIPOrEndpoint, ":") {
		if targetPort == protocol.DefaultKtdPort {
			return podIPOrEndpoint
		}
		host, _, err := net.SplitHostPort(podIPOrEndpoint)
		if err == nil {
			return net.JoinHostPort(host, strconv.Itoa(targetPort))
		}
	}
	return net.JoinHostPort(podIPOrEndpoint, strconv.Itoa(targetPort))
}
