package apiserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kontinue-sh/kontinue/internal/config"
	"github.com/kontinue-sh/kontinue/internal/health"
	"github.com/kontinue-sh/kontinue/internal/noderpc"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/semaphore"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
)

type ServerConfig struct {
	VolumeStoreID       string
	RequireEgressPolicy bool
	MaxForkChildren     int
	ForkParallelism     int
	NodeRPC             *noderpc.Identity
	TraceCredentials    telemetry.OperatorCredentials
	TenantKeys          TenantKeys
	TenantKeyFile       *config.ProjectedFile[TenantKeys]
	FileURLSecret       string
	FileURLKeyFile      *config.ProjectedFile[config.SecretList]
	Meta                store.MetadataStore
	Catalog             store.RuntimeCatalog
	Placement           *PlacementEngine
	Replenisher         *CarrierPoolReplenisher
	Kubelet             KubeletCheckpointer
	Recorder            *telemetry.FlightRecorder
	SandboxDom          string
	ReuseSlots          bool
	// CAS enables physical orphan chunk / artifact deletion during snapshot GC sweeps.
	CAS interface {
		GetManifest(ctx context.Context, snapshotID string) (*protocol.SnapshotManifest, error)
		DeleteBlob(ctx context.Context, key string) error
	}
}

// Server implements kontinue-apiserver's synchronous REST lifecycle API, idle evictor, and snapshot GC.
type Server struct {
	activationOffers workerOffers
	forkWorkers      *semaphore.Weighted
	cfg              ServerConfig
	ktdClient        *protocol.KtdClient
	mux              *http.ServeMux
	nodeConnMu       sync.Mutex
	nodeConns        map[workerEndpoint]*grpc.ClientConn
	staticFileKeys   config.SecretList
	webhookClient    *http.Client
	webhookWake      chan struct{}
}

func NewServer(cfg ServerConfig) *Server {
	if cfg.MaxForkChildren <= 0 {
		cfg.MaxForkChildren = DefaultMaxForkChildren
	}
	if cfg.ForkParallelism <= 0 {
		cfg.ForkParallelism = DefaultForkParallelism
	}
	if cfg.SandboxDom == "" {
		cfg.SandboxDom = "sandbox.local"
	}
	if cfg.Placement == nil {
		var cold ColdSlotAllocator
		if cfg.Replenisher != nil {
			cold = cfg.Replenisher
		}
		cfg.Placement = NewPlacementEngine(cfg.Catalog, cold)
	}
	var staticKeys config.SecretList
	if cfg.FileURLKeyFile == nil {
		key := cfg.FileURLSecret
		if key == "" {
			key = randHex(32)
		}
		staticKeys = config.SecretList{[]byte(key)}
	}
	s := &Server{
		forkWorkers:    semaphore.NewWeighted(int64(cfg.ForkParallelism)),
		cfg:            cfg,
		ktdClient:      protocol.NewKtdClient(30 * time.Second),
		mux:            http.NewServeMux(),
		nodeConns:      make(map[workerEndpoint]*grpc.ClientConn),
		staticFileKeys: staticKeys,
		webhookWake:    make(chan struct{}, 4),
		webhookClient:  &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	s.registerRoutes()
	return s
}

func (s *Server) Handler() http.Handler {
	return telemetry.HTTPMiddleware("kontinue-apiserver", s.mux)
}

func (s *Server) Close() {
	s.nodeConnMu.Lock()
	defer s.nodeConnMu.Unlock()
	for _, cc := range s.nodeConns {
		_ = cc.Close()
	}
}

func (s *Server) registerRoutes() {
	checks := []func(context.Context) error{s.cfg.Meta.Ping, s.cfg.Catalog.Ping}
	if s.cfg.TenantKeyFile != nil {
		checks = append(checks, func(context.Context) error { _, err := s.cfg.TenantKeyFile.Get(); return err })
	}
	if s.cfg.FileURLKeyFile != nil {
		checks = append(checks, func(context.Context) error { _, err := s.signingKeys(); return err })
	}
	s.mux.HandleFunc("GET /readyz", health.Readiness(checks...))
	s.mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	s.mux.HandleFunc("/metrics", s.metrics)
	s.mux.Handle("/v1/dashboard", s.tenantHandler(http.HandlerFunc(s.handleDashboard)))
	s.mux.HandleFunc("POST /internal/gateway/sandboxes/{id}/{action}", s.gatewayAction)
	s.mux.HandleFunc(protocol.PathDebugTraces, s.cfg.TraceCredentials.Handler(s.cfg.Recorder))
	s.mux.Handle("/v1/templates", s.tenantHandler(http.HandlerFunc(s.handleTemplates)))
	s.mux.Handle("/v1/templates/", s.tenantHandler(http.HandlerFunc(s.handleTemplateByID)))
	s.mux.Handle("/v1/sandboxes", s.tenantHandler(http.HandlerFunc(s.handleSandboxes)))
	s.mux.Handle("/v1/sandboxes/", s.tenantHandler(http.HandlerFunc(s.handleSandboxActions)))
	s.mux.Handle("/v1/snapshots", s.tenantHandler(http.HandlerFunc(s.handleSnapshots)))
	s.mux.Handle("/v1/snapshots/", s.tenantHandler(http.HandlerFunc(s.handleSnapshotByID)))
	s.mux.Handle("/v1/volumes", s.tenantHandler(http.HandlerFunc(s.handleVolumes)))
	s.mux.Handle("/v1/volumes/", s.tenantHandler(http.HandlerFunc(s.handleVolumeByID)))
	s.mux.Handle("/v1/webhooks", s.tenantHandler(http.HandlerFunc(s.handleWebhooks)))
	s.mux.Handle("/v1/webhooks/", s.tenantHandler(http.HandlerFunc(s.handleWebhookByID)))
}

type CreateTemplateRequest struct {
	TemplateID    string `json:"templateId,omitempty"`
	Name          string `json:"name"`
	BaseImage     string `json:"baseImage"`
	WarmupScript  string `json:"warmupScript,omitempty"`
	Tier          string `json:"tier,omitempty"`
	PinInL1Tmpfs  bool   `json:"pinInL1Tmpfs"`
	TraceHotPages bool   `json:"traceHotPages"`
}

type TemplateTagRequest struct {
	Tag        string `json:"tag"`
	SnapshotID string `json:"snapshotId,omitempty"`
}

type CreateSandboxRequest struct {
	EgressPolicy                *protocol.EgressPolicy `json:"egressPolicy,omitempty"`
	RequestKey                  string                 `json:"-"`
	SandboxID                   string                 `json:"sandboxId,omitempty"`
	TemplateID                  string                 `json:"templateId,omitempty"`
	SnapshotID                  string                 `json:"snapshotId,omitempty"`
	BaseImage                   string                 `json:"baseImage,omitempty"`
	Tier                        string                 `json:"tier,omitempty"`
	EnvVars                     map[string]string      `json:"envVars,omitempty"`
	IdleTimeoutSeconds          int64                  `json:"idleTimeoutSeconds,omitempty"`
	CPUMillis                   int64                  `json:"cpuMillis,omitempty"`
	MemoryBytes                 int64                  `json:"memoryBytes,omitempty"`
	AllowFilesystemOnlyFallback bool                   `json:"allowFilesystemOnlyFallback,omitempty"`
	Metadata                    map[string]string      `json:"metadata,omitempty"`
	Volumes                     []protocol.VolumeMount `json:"volumes,omitempty"`
}

type UpdateSandboxTimeoutRequest struct {
	IdleTimeoutSeconds int64 `json:"idleTimeoutSeconds"`
}

type CreateSnapshotRequest struct {
	SnapshotID string `json:"snapshotId,omitempty"`
}

type CreateVolumeRequest struct {
	VolumeID string            `json:"volumeId,omitempty"`
	Name     string            `json:"name,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

type ForkSandboxRequest struct {
	RequestKey string                  `json:"-"`
	Count      int                     `json:"count"`
	EnvVars    map[string]string       `json:"envVars,omitempty"`
	Children   []store.ForkChildConfig `json:"children,omitempty"`
}

func (s *Server) handleTemplates(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		list, err := s.cfg.Meta.ListTemplates(r.Context())
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		public := make([]templateResponse, 0, len(list))
		for i := range list {
			if visible(r.Context(), list[i].TenantID) {
				public = append(public, publicTemplate(&list[i]))
			}
		}
		writeJSON(w, http.StatusOK, public)
	case http.MethodPost:
		var req CreateTemplateRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			writeProblem(w, r, invalidJSON, err)
			return
		}
		tpl, err := s.BuildGoldenTemplate(r.Context(), req)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusCreated, publicTemplate(tpl))
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}

func (s *Server) handleTemplateByID(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.Trim(strings.TrimPrefix(r.URL.Path, "/v1/templates/"), "/")
	parts := strings.Split(trimmed, "/")
	if len(parts) == 2 && parts[1] == "builds" {
		tpl, err := s.template(r.Context(), parts[0])
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		if r.Method == http.MethodPost {
			var req CreateTemplateRequest
			if r.Body != nil && r.ContentLength != 0 {
				if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
					writeProblem(w, r, invalidJSON, err)
					return
				}
			}
			rebuilt, err := s.RebuildGoldenTemplate(r.Context(), tpl.TemplateID, req)
			if err != nil {
				writeLifecycleError(w, r, err)
				return
			}
			writeJSON(w, http.StatusCreated, publicTemplate(rebuilt))
			return
		}
		if r.Method == http.MethodGet {
			out := make([]templateBuildResponse, 0, len(tpl.History))
			for _, build := range tpl.History {
				out = append(out, publicTemplateBuild(build))
			}
			writeJSON(w, http.StatusOK, out)
			return
		}
		writeProblem(w, r, methodNotAllowed, nil)
		return
	}
	if len(parts) == 2 && parts[1] == "logs" {
		if r.Method != http.MethodGet {
			writeProblem(w, r, methodNotAllowed, nil)
			return
		}
		tpl, err := s.template(r.Context(), parts[0])
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"templateId": tpl.TemplateID, "version": tpl.Version, "phase": tpl.Phase, "statusMessage": tpl.StatusMessage, "logs": append([]string(nil), tpl.BuildLogs...)})
		return
	}
	if len(parts) == 2 && parts[1] == "tags" {
		if r.Method != http.MethodPost {
			writeProblem(w, r, methodNotAllowed, nil)
			return
		}
		var req TemplateTagRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			writeProblem(w, r, invalidJSON, err)
			return
		}
		unlock, err := s.lockTemplateMutation(r.Context(), parts[0])
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		defer unlock()
		tpl, err := s.template(r.Context(), parts[0])
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		if strings.TrimSpace(req.Tag) == "" {
			writeProblem(w, r, invalidJSON, fmt.Errorf("tag is required"))
			return
		}
		snapshotID := req.SnapshotID
		if snapshotID == "" {
			snapshotID = tpl.GoldenSnapshotID
		}
		if snapshotID == "" {
			writeProblem(w, r, transitionInProgress, fmt.Errorf("template has no ready snapshot"))
			return
		}
		snapshot, err := s.cfg.Meta.GetSnapshot(r.Context(), snapshotID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		if snapshot.TemplateID != tpl.TemplateID || !s.snapshotVisible(r.Context(), snapshot) {
			writeProblem(w, r, resourceNotFound, store.ErrNotFound)
			return
		}
		if tpl.Tags[req.Tag] == snapshotID {
			writeJSON(w, http.StatusOK, publicTemplate(tpl))
			return
		}
		if tpl.Tags == nil {
			tpl.Tags = make(map[string]string)
		}
		tpl.Tags[req.Tag] = snapshotID
		if err := s.cfg.Meta.UpdateTemplate(r.Context(), tpl, recordEvent("template.tag.updated", tpl, publicTemplate)); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		s.wakeWebhookWorker()
		writeJSON(w, http.StatusOK, publicTemplate(tpl))
		return
	}
	if len(parts) != 1 || parts[0] == "" {
		writeProblem(w, r, resourceNotFound, nil)
		return
	}
	id := parts[0]
	if r.Method == http.MethodDelete {
		unlock, err := s.lockTemplateMutation(r.Context(), id)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		defer unlock()
	}
	tpl, err := s.template(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeProblem(w, r, templateNotFound, err)
		return
	}
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, publicTemplate(tpl))
	case http.MethodDelete:
		if templateBuildActive(tpl) {
			writeProblem(w, r, transitionInProgress, fmt.Errorf("template build is still active"))
			return
		}
		if err := s.cfg.Meta.DeleteTemplate(r.Context(), id); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		s.wakeWebhookWorker()
		w.WriteHeader(http.StatusNoContent)
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}

func (s *Server) handleSnapshots(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		all, err := s.cfg.Meta.ListAllSnapshots(r.Context())
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		out := make([]snapshotResponse, 0, len(all))
		for i := range all {
			if s.snapshotVisible(r.Context(), &all[i]) {
				out = append(out, publicSnapshot(&all[i]))
			}
		}
		writeJSON(w, http.StatusOK, out)
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}

func (s *Server) handleVolumes(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		volumes, err := s.cfg.Meta.ListVolumes(r.Context())
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		out := make([]store.VolumeRecord, 0, len(volumes))
		for i := range volumes {
			if visible(r.Context(), volumes[i].TenantID) {
				out = append(out, volumes[i])
			}
		}
		writeJSON(w, http.StatusOK, out)
	case http.MethodPost:
		var req CreateVolumeRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			writeProblem(w, r, invalidJSON, err)
			return
		}
		if req.VolumeID == "" {
			req.VolumeID = "vol-" + randHex(8)
		}
		if !protocol.ValidVolumeID(req.VolumeID) {
			writeProblem(w, r, invalidVolume, nil)
			return
		}
		volume := &store.VolumeRecord{TenantID: tenantID(r.Context()), VolumeID: req.VolumeID, Name: req.Name, Metadata: req.Metadata}
		if err := s.cfg.Meta.CreateVolume(r.Context(), volume); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		s.wakeWebhookWorker()
		writeJSON(w, http.StatusCreated, volume)
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}

func (s *Server) handleVolumeByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/volumes/")
	volume, err := s.volume(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeProblem(w, r, resourceNotFound, err)
		return
	}
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, volume)
	case http.MethodDelete:
		if err := s.cfg.Meta.DeleteVolume(r.Context(), volume); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		s.wakeWebhookWorker()
		w.WriteHeader(http.StatusNoContent)
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}

func (s *Server) handleSnapshotByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/snapshots/")
	snapshot, err := s.cfg.Meta.GetSnapshot(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeProblem(w, r, resourceNotFound, err)
		return
	}
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	if !s.snapshotVisible(r.Context(), snapshot) {
		writeProblem(w, r, resourceNotFound, store.ErrNotFound)
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, publicSnapshot(snapshot))
	case http.MethodDelete:
		if err := s.cfg.Meta.MarkSnapshotSuperseded(r.Context(), id); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}

func (s *Server) snapshotVisible(ctx context.Context, snapshot *store.SnapshotRecord) bool {
	return snapshotVisible(ctx, s.cfg.Meta, snapshot)
}

func snapshotVisible(ctx context.Context, sources store.SandboxSources, snapshot *store.SnapshotRecord) bool {
	if snapshot.Kind == protocol.SnapshotKindGoldenTemplate && !snapshot.OwnerBound {
		// An older publisher could take the tenant from an unrelated sandbox
		// with the same name as its builder. Only the template identifies it.
		tpl, err := sources.GetTemplate(ctx, snapshot.TemplateID)
		return err == nil && templateOwnsSnapshot(tpl, snapshot.SnapshotID) && visible(ctx, tpl.TenantID)
	}
	if snapshot.TenantID != "" {
		return visible(ctx, snapshot.TenantID)
	}
	if snapshot.SourceSandboxID != "" {
		sandbox, err := sources.GetSandbox(ctx, snapshot.SourceSandboxID)
		return err == nil && !sandbox.CreatedAt.IsZero() && !sandbox.CreatedAt.After(snapshot.CreatedAt) && visible(ctx, sandbox.TenantID)
	}
	if snapshot.TemplateID != "" {
		tpl, err := sources.GetTemplate(ctx, snapshot.TemplateID)
		return err == nil && templateOwnsSnapshot(tpl, snapshot.SnapshotID) && visible(ctx, tpl.TenantID)
	}
	return visible(ctx, "")
}

func (s *Server) handleSandboxes(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		params := r.URL.Query()
		limit := 100
		if parsed, err := strconv.Atoi(params.Get("limit")); err == nil {
			limit = parsed
		}
		page, nextCursor, err := s.cfg.Meta.ListSandboxPage(r.Context(), store.SandboxPageQuery{
			TenantID: tenantID(r.Context()), State: store.SandboxState(params.Get("state")),
			TemplateID: params.Get("templateId"), Cursor: params.Get("cursor"), Limit: limit,
		})
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		items := make([]sandboxResponse, len(page))
		for i := range page {
			items[i] = publicSandbox(&page[i])
		}
		writeJSON(w, http.StatusOK, map[string]any{"sandboxes": items, "nextCursor": nextCursor})
		return
	}
	if r.Method != http.MethodPost {
		writeProblem(w, r, methodNotAllowed, nil)
		return
	}
	var req CreateSandboxRequest
	decoder := json.NewDecoder(io.LimitReader(r.Body, 2<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		writeSandboxDecodeError(w, r, err)
		return
	}
	req.RequestKey = r.Header.Get(protocol.HeaderIdempotencyKey)
	sbx, err := s.CreateSandbox(r.Context(), req)
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, issueSandbox(sbx))
}

func (s *Server) handleSandboxActions(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/v1/sandboxes/")
	parts := strings.Split(strings.Trim(trimmed, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		writeProblem(w, r, missingSandboxID, nil)
		return
	}
	sandboxID := parts[0]
	if len(parts) == 3 && parts[1] == "files" && parts[2] == "urls" && r.Method == http.MethodPost {
		var req SignedFileURLRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			writeProblem(w, r, invalidJSON, err)
			return
		}
		response, err := s.createSignedFileURL(r.Context(), sandboxID, req)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusCreated, response)
		return
	}
	if len(parts) > 2 {
		writeProblem(w, r, unknownSandboxAction, nil)
		return
	}
	if len(parts) == 2 && parts[1] == "files" && (r.Method == http.MethodGet || r.Method == http.MethodPut) {
		s.serveSignedFile(w, r, sandboxID)
		return
	}
	if len(parts) == 2 && parts[1] == "events" && r.Method == http.MethodGet {
		sbx, err := s.sandbox(r.Context(), sandboxID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"events": []map[string]any{{"type": "sandbox." + strings.ToLower(string(sbx.State)), "sandboxId": sbx.SandboxID, "state": sbx.State, "executionId": sbx.ExecutionID, "lifecycleId": sbx.LifecycleID, "at": sbx.UpdatedAt}}})
		return
	}
	if len(parts) == 2 && parts[1] == "logs" && r.Method == http.MethodGet {
		sbx, err := s.sandbox(r.Context(), sandboxID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		pid, err := strconv.Atoi(r.URL.Query().Get("pid"))
		if err != nil || pid <= 0 || sbx.State != store.SandboxStateRunning {
			writeProblem(w, r, resourceNotFound, fmt.Errorf("running sandbox and positive pid are required"))
			return
		}
		route, err := s.routeForExecution(r.Context(), sbx)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		addr := route.PodIP
		if _, _, splitErr := net.SplitHostPort(addr); splitErr != nil {
			addr = net.JoinHostPort(addr, strconv.Itoa(protocol.DefaultKtdPort))
		}
		logs, err := s.ktdClient.ProcessLogs(r.Context(), addr, sbx.AccessToken, pid)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, logs)
		return
	}

	if len(parts) == 1 {
		switch r.Method {
		case http.MethodGet:
			sbx, err := s.sandbox(r.Context(), sandboxID)
			if errors.Is(err, store.ErrNotFound) {
				writeProblem(w, r, sandboxNotFound, err)
				return
			}
			if err != nil {
				writeLifecycleError(w, r, err)
				return
			}
			writeJSON(w, http.StatusOK, publicSandbox(sbx))
		case http.MethodDelete:
			deleted, err := s.deleteSandbox(r.Context(), sandboxID)
			if (!deleted && err == nil) || errors.Is(err, errOtherTenant) {
				// A retry after the sweeper commits deletion succeeds for its owner.
				// A same-name sandbox owned by someone else stays undisclosed.
				found, lookupErr := s.cfg.Meta.HasSandboxDeleteReceipt(r.Context(), sandboxID, tenantID(r.Context()))
				if lookupErr != nil {
					err = lookupErr
				} else if found {
					err = nil
				} else {
					err = store.ErrNotFound
				}
			}
			if err != nil {
				writeLifecycleError(w, r, err)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			writeProblem(w, r, methodNotAllowed, nil)
		}
		return
	}

	if r.Method != http.MethodPost {
		writeProblem(w, r, methodNotAllowed, nil)
		return
	}
	switch parts[1] {
	case "suspend":
		snap, err := s.SuspendSandbox(r.Context(), sandboxID)
		if err != nil {
			if errors.Is(err, store.ErrTransitionLocked) {
				writeProblem(w, r, transitionInProgress, err)
				return
			}
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, publicSnapshot(snap))
	case "resume":
		sbx, err := s.ResumeSandbox(r.Context(), sandboxID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, publicSandbox(sbx))
	case "fork":
		var fReq ForkSandboxRequest
		if r.Body != nil && r.ContentLength != 0 {
			decoder := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&fReq); err != nil {
				writeSandboxDecodeError(w, r, err)
				return
			}
		}
		fReq.RequestKey = r.Header.Get(protocol.HeaderIdempotencyKey)
		forks, err := s.ForkSandboxWithResults(r.Context(), sandboxID, fReq)
		if err != nil {
			switch {
			case errors.Is(err, store.ErrTransitionLocked):
				writeProblem(w, r, transitionInProgress, err)
			case errors.Is(err, store.ErrStaleExecutionFence):
				writeProblem(w, r, staleExecution, err)
			default:
				writeLifecycleError(w, r, err)
			}
			return
		}
		status, response := forkResponse(forks, issueSandbox)
		writeJSON(w, status, response)
	case "connect":
		sbx, err := s.ResumeSandbox(r.Context(), sandboxID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		if err := s.enqueueWebhookEvent(r.Context(), tenantID(r.Context()), "sandbox.connected", publicSandbox(sbx)); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, issueSandbox(sbx))
	case "timeout":
		var timeoutReq UpdateSandboxTimeoutRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&timeoutReq); err != nil {
			writeProblem(w, r, invalidJSON, err)
			return
		}
		sbx, err := s.UpdateSandboxTimeout(r.Context(), sandboxID, timeoutReq.IdleTimeoutSeconds)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, publicSandbox(sbx))
	case "snapshots":
		var snapshotReq CreateSnapshotRequest
		if r.Body != nil && r.ContentLength != 0 {
			if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&snapshotReq); err != nil {
				writeProblem(w, r, invalidJSON, err)
				return
			}
		}
		snapshot, err := s.CreatePersistentSnapshot(r.Context(), sandboxID, snapshotReq.SnapshotID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusCreated, publicSnapshot(snapshot))
	default:
		writeProblem(w, r, unknownSandboxAction, nil)
	}
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	sandboxes, err := s.cfg.Meta.ListSandboxes(r.Context())
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	counts := make(map[store.SandboxState]int)
	for _, sandbox := range sandboxes {
		if visible(r.Context(), sandbox.TenantID) {
			counts[sandbox.State]++
		}
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	for _, state := range []store.SandboxState{store.SandboxStateCreating, store.SandboxStateRunning, store.SandboxStateSuspended, store.SandboxStateFailed} {
		fmt.Fprintf(w, "kontinue_sandboxes{state=%q} %d\n", state, counts[state])
	}
	volumes, err := s.cfg.Meta.ListVolumes(r.Context())
	if err == nil {
		count := 0
		for _, volume := range volumes {
			if visible(r.Context(), volume.TenantID) {
				count++
			}
		}
		fmt.Fprintf(w, "kontinue_volumes %d\n", count)
	}
}

// CreateSandbox persists an execution and activates its assigned Carrier.
func (s *Server) CreateSandbox(ctx context.Context, req CreateSandboxRequest) (_ *store.SandboxRecord, retErr error) {
	var createKey, requestHash string
	if req.RequestKey != "" {
		createKey = createKeyDigest(ctx, req.RequestKey)
		raw, err := json.Marshal(req)
		if err != nil {
			return nil, err
		}
		requestHash = protocol.AccessDigest(string(raw))
		if req.SandboxID == "" {
			req.SandboxID = "sbx-" + createKey[:24]
		}
	}
	if req.SandboxID == "" {
		req.SandboxID = "sbx-" + randHex(6)
	}
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "apiserver.create_sandbox",
		attribute.String(telemetry.AttrSandboxID, req.SandboxID),
		attribute.String(telemetry.AttrTemplateID, req.TemplateID),
	)
	defer func() { telemetry.EndSpan(span, retErr) }()

	// The primary key arbitrates simultaneous creates. A retry can arrive
	// after its template has changed or disappeared, so replay the existing
	// intent even if resolving the new request's inputs failed.
	sbx, snapshot, err := s.createSandboxRecord(ctx, req, createKey, requestHash)
	if err != nil {
		if ctx.Err() != nil || (errors.Is(err, store.ErrSandboxExists) && createKey == "") {
			return nil, err
		}
		existing, readErr := s.cfg.Meta.GetSandbox(ctx, req.SandboxID)
		if readErr == nil {
			return s.replayCreate(ctx, existing, createKey, requestHash)
		}
		if !errors.Is(readErr, store.ErrNotFound) {
			return nil, readErr
		}
		return nil, err
	}
	lock := &activationLock{}
	defer lock.close()
	return s.advanceWithSnapshot(ctx, sbx, lock, snapshot)
}

func (s *Server) replayCreate(ctx context.Context, observed *store.SandboxRecord, key, hash string) (*store.SandboxRecord, error) {
	if key == "" || observed.CreateKey != key || observed.CreateRequestHash != hash || !visible(ctx, observed.TenantID) {
		return nil, store.ErrSandboxExists
	}
	lock, err := s.lockActivation(ctx, observed.SandboxID)
	if err != nil {
		return nil, err
	}
	defer lock.close()
	sb, err := s.cfg.Meta.GetSandbox(ctx, observed.SandboxID)
	if err != nil {
		return nil, err
	}
	if sb.LifecycleID != observed.LifecycleID || sb.CreateKey != key || sb.CreateRequestHash != hash || !visible(ctx, sb.TenantID) {
		return nil, store.ErrSandboxExists
	}
	if sb.State == store.SandboxStateCreating {
		return s.advanceActivation(ctx, sb, lock)
	}
	return s.replaySandbox(ctx, sb)
}

func (s *Server) createSandboxRecord(ctx context.Context, req CreateSandboxRequest, createKey, requestHash string) (*store.SandboxRecord, *store.SnapshotRecord, error) {
	var sb *store.SandboxRecord
	var snap *store.SnapshotRecord
	build := func(sources store.SandboxSources) (*store.SandboxRecord, error) {
		var err error
		sb, snap, err = buildSandboxIntent(ctx, sources, req, createKey, requestHash)
		return sb, err
	}
	var err error
	if req.SnapshotID != "" || req.TemplateID != "" {
		err = s.cfg.Meta.CreateSandboxFromSnapshot(ctx, build)
	} else if _, err = build(s.cfg.Meta); err == nil {
		err = s.cfg.Meta.CreateSandbox(ctx, sb)
	}
	if err != nil {
		return nil, nil, err
	}
	return sb, snap, nil
}

func buildSandboxIntent(ctx context.Context, sources store.SandboxSources, req CreateSandboxRequest, createKey, requestHash string) (*store.SandboxRecord, *store.SnapshotRecord, error) {
	var snap *store.SnapshotRecord
	var err error
	baseImage := req.BaseImage
	tier := req.Tier
	if req.SnapshotID != "" {
		snap, err = sources.GetSnapshot(ctx, req.SnapshotID)
		if err != nil {
			return nil, nil, err
		}
		if snap.Superseded || !snapshotVisible(ctx, sources, snap) {
			return nil, nil, store.ErrNotFound
		}
		baseImage = snap.BaseImage
	}
	if req.TemplateID != "" {
		tpl, err := visibleTemplate(ctx, sources, req.TemplateID)
		if err != nil {
			return nil, nil, fmt.Errorf("load template %s: %w", req.TemplateID, err)
		}
		if tpl.Phase != "Ready" || tpl.GoldenSnapshotID == "" {
			return nil, nil, store.ErrTransitionLocked
		}
		if snap == nil {
			baseImage = tpl.BaseImage
		}
		if tier == "" {
			tier = tpl.Tier
		}
		if snap == nil && tpl.GoldenSnapshotID != "" {
			snap, err = sources.GetSnapshot(ctx, tpl.GoldenSnapshotID)
			if err != nil {
				return nil, nil, err
			}
			if snap.TemplateID != tpl.TemplateID || !snapshotVisible(ctx, sources, snap) {
				return nil, nil, store.ErrNotFound
			}
		}
	} else if snap != nil {
		req.TemplateID = snap.TemplateID
		if tier == "" {
			tier = snap.CarrierTier
		}
		// Older snapshots stored their template ID but not the Carrier tier.
		// Use the original template when it still exists under the same owner.
		if tier == "" && snap.TemplateID != "" {
			tpl, err := visibleTemplate(ctx, sources, snap.TemplateID)
			switch {
			case err == nil:
				if !tpl.CreatedAt.After(snap.CreatedAt) {
					tier = tpl.Tier
				}
			case !errors.Is(err, store.ErrNotFound) && !errors.Is(err, errOtherTenant):
				return nil, nil, err
			}
		}
	}
	if tier == "" {
		tier = protocol.DefaultCarrierTier
	}
	for _, mount := range req.Volumes {
		if !mount.Valid() {
			return nil, nil, errInvalidVolumeMount
		}
	}

	var inherited *protocol.EgressPolicy
	var snapID, bootTok string
	if snap != nil {
		inherited = snap.EgressPolicy
		snapID = snap.SnapshotID
		bootTok = snap.BootstrapToken
	}
	if bootTok == "" {
		bootTok = "boot-" + randHex(12)
	}
	policy, err := protocol.RestrictEgress(inherited, req.EgressPolicy)
	if err != nil {
		return nil, nil, err
	}
	sbx := &store.SandboxRecord{EgressPolicy: policy, CreateKey: createKey, CreateRequestHash: requestHash, TenantID: tenantID(ctx), SandboxID: req.SandboxID, TemplateID: req.TemplateID, BaseImage: baseImage, Tier: tier,
		State: store.SandboxStateCreating, ExecutionID: initialExecutionID(snap), LifecycleID: "life-" + randHex(6), ActiveSnapshotID: snapID,
		AccessToken: "kt_live_" + randHex(16), BootstrapToken: bootTok, EnvVars: req.EnvVars, IdleTimeoutSeconds: req.IdleTimeoutSeconds,
		CPUMillis: req.CPUMillis, MemoryBytes: req.MemoryBytes, AllowFilesystemOnlyFallback: req.AllowFilesystemOnlyFallback, Metadata: req.Metadata, Volumes: req.Volumes}
	return sbx, snap, nil
}

// A memory restore brings the guest's execution fence back with its processes.
// Template builders always checkpoint at generation one. Older sandbox
// checkpoints did not record their generation, and the source may be gone.
func initialExecutionID(snap *store.SnapshotRecord) int64 {
	if snap == nil || snap.Kind == protocol.SnapshotKindGoldenTemplate {
		return 1
	}
	if snap.SourceExecutionID > 0 {
		return snap.SourceExecutionID
	}
	// Legacy generations counted individual completed lifecycle transitions
	// from one. Reserve a disjoint, JSON-exact starting point for their clones.
	const legacyRestoreGeneration = 1 << 48
	return legacyRestoreGeneration
}

func (s *Server) UpdateSandboxTimeout(ctx context.Context, sandboxID string, idleTimeoutSeconds int64) (*store.SandboxRecord, error) {
	if idleTimeoutSeconds < 0 {
		return nil, fmt.Errorf("idleTimeoutSeconds must be non-negative")
	}
	unlock, err := s.lockExecution(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	sbx, err := s.sandbox(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	if sbx.IdleTimeoutSeconds == idleTimeoutSeconds {
		return sbx, nil
	}
	sbx.IdleTimeoutSeconds = idleTimeoutSeconds
	if err := s.cfg.Meta.SaveSandboxWithEvent(ctx, sbx, recordEvent("sandbox.timeout.updated", sbx, publicSandbox)); err != nil {
		return nil, err
	}
	s.wakeWebhookWorker()
	return sbx, nil
}

func (s *Server) CreatePersistentSnapshot(ctx context.Context, sandboxID, requestedID string) (*store.SnapshotRecord, error) {
	return s.createPersistentSnapshot(ctx, sandboxID, requestedID, "")
}

func (s *Server) createPersistentSnapshot(ctx context.Context, sandboxID, requestedID, observedLife string) (*store.SnapshotRecord, error) {
	if requestedID != "" && !protocol.ValidSnapshotID(requestedID) {
		return nil, errInvalidSnapshotID
	}
	unlock, err := s.lockExecution(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	sbx, err := s.sandbox(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	if observedLife != "" && (sbx.LifecycleID != observedLife || sbx.PendingPersistentSnapshotID != requestedID) {
		return nil, store.ErrStaleExecutionFence
	}
	if sbx.State != store.SandboxStateRunning {
		return nil, store.ErrTransitionLocked
	}
	snapshotID := requestedID
	if snapshotID == "" {
		snapshotID = sbx.PendingPersistentSnapshotID
	}
	if snapshotID == "" {
		snapshotID = "snap-persistent-" + randHex(12)
	}
	return s.captureSandbox(ctx, sbx, nil, snapshotID, protocol.SnapshotKindPersistent, checkpointCaptureIfMissing)
}

// A session-scoped lock covers checkpoint, upload and commit, regardless of their duration.
func (s *Server) lockExecution(ctx context.Context, id string) (func(), error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "apiserver.acquire_execution_lock",
		attribute.String(telemetry.AttrSandboxID, id))
	release, ok, err := s.cfg.Meta.TryLeader(ctx, "sandbox/"+id)
	if err == nil && !ok {
		err = store.ErrTransitionLocked
	}
	telemetry.EndSpan(span, err)
	return release, err
}

// SuspendSandbox checkpoints a running sandbox via Kubelet's native /checkpoint API,
// diffs 2MiB chunks against its parent template, releases 100% of container RAM, and marks it SUSPENDED.
func (s *Server) SuspendSandbox(ctx context.Context, sandboxID string) (*store.SnapshotRecord, error) {
	return s.suspendSandbox(ctx, sandboxID, nil)
}

func (s *Server) suspendSandbox(ctx context.Context, sandboxID string, observed *store.SandboxRecord) (_ *store.SnapshotRecord, retErr error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "apiserver.suspend_sandbox",
		attribute.String(telemetry.AttrSandboxID, sandboxID),
	)

	defer func() { telemetry.EndSpan(span, retErr) }()

	unlock, err := s.lockExecution(ctx, sandboxID)
	if err != nil {
		retErr = err
		return nil, err
	}
	defer unlock()

	sbx, err := s.sandbox(ctx, sandboxID)
	if err != nil {
		retErr = err
		return nil, err
	}
	if sbx.PendingFork != nil || sbx.PendingPersistentSnapshotID != "" {
		return nil, store.ErrTransitionLocked
	}
	if observed != nil && (sbx.ExecutionID != observed.ExecutionID || sbx.State != observed.State || sbx.LifecycleID != observed.LifecycleID) {
		return nil, store.ErrStaleExecutionFence
	}
	if sbx.State == store.SandboxStateSuspended && sbx.ActiveSnapshotID != "" {
		if err := s.finishSuspendRelease(ctx, sbx); err != nil {
			return nil, err
		}
		return s.cfg.Meta.GetSnapshot(ctx, sbx.ActiveSnapshotID)
	}
	if sbx.State != store.SandboxStateRunning && sbx.State != store.SandboxStateSuspending {
		return nil, fmt.Errorf("cannot suspend sandbox in state %s", sbx.State)
	}
	route, err := s.routeForExecution(ctx, sbx)
	if err != nil {
		return nil, err
	}
	if err := s.cfg.Catalog.DrainRoute(ctx, *route, sbx.PlacementWriter); err != nil {
		return nil, err
	}

	if sbx.State == store.SandboxStateRunning {
		sbx.State = store.SandboxStateSuspending
		sbx.PendingSnapshotID = "snap-susp-" + randHex(12)
		if err := s.cfg.Meta.SaveSandbox(ctx, sbx); err != nil {
			return nil, err
		}
	}
	if sbx.PendingSnapshotID == "" {
		return nil, fmt.Errorf("suspending sandbox has no pending snapshot")
	}
	snapRec, err := s.capturedSnapshot(ctx, sbx.PendingSnapshotID, sbx.TenantID, sbx.SandboxID, sbx.BootstrapToken, protocol.SnapshotKindSessionSuspend)
	if errors.Is(err, store.ErrNotFound) {
		snapRec, err = s.captureSandbox(ctx, sbx, route, sbx.PendingSnapshotID, protocol.SnapshotKindSessionSuspend, checkpointCaptureIfMissing)
	}
	if err != nil {
		return nil, err
	}

	if err := s.commitSuspendedSnapshot(ctx, sbx, snapRec, route.NodeID); err != nil {
		return nil, err
	}
	return snapRec, nil
}

func (s *Server) commitSuspendedSnapshot(ctx context.Context, sbx *store.SandboxRecord, snapRec *store.SnapshotRecord, originNodeID string) error {
	previous := sbx.ActiveSnapshotID
	sbx.State = store.SandboxStateSuspended
	sbx.ActiveSnapshotID = snapRec.SnapshotID
	sbx.PendingSnapshotID = ""
	sbx.OriginNodeID = originNodeID
	// Preserve the old allocation until node cleanup is acknowledged.
	if err := s.cfg.Meta.SaveSandboxWithEvent(ctx, sbx, recordEvent("sandbox.suspended", snapRec, publicSnapshot)); err != nil {
		return err
	}
	s.wakeWebhookWorker()
	if previous != "" {
		if snap, err := s.cfg.Meta.GetSnapshot(ctx, previous); err == nil && snap.Kind == protocol.SnapshotKindSessionSuspend {
			_ = s.cfg.Meta.MarkSnapshotSuperseded(ctx, previous)
		}
	}
	return s.finishSuspendRelease(ctx, sbx)
}

func (s *Server) finishSuspendRelease(ctx context.Context, sbx *store.SandboxRecord) error {
	if sbx.CurrentSlotID == "" {
		return nil
	}
	if err := s.releaseExecution(ctx, sbx); err != nil {
		return err
	}
	sbx.CurrentNodeID = ""
	sbx.CurrentSlotID = ""
	sbx.PodIP = ""
	return s.cfg.Meta.SaveSandbox(ctx, sbx)
}

func (s *Server) releaseExecution(ctx context.Context, sbx *store.SandboxRecord) error {
	route, err := s.routeForExecution(ctx, sbx)
	if err != nil {
		return err
	}
	nc, err := s.nodeClient(ctx, route.NodeID, route.NodeGRPCAddr)
	if err != nil {
		return err
	}
	releaseCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	released, err := nc.ReleaseSlot(releaseCtx, &protocol.ReleaseSlotRequest{SlotID: sbx.CurrentSlotID, SandboxID: sbx.SandboxID, ExecutionID: sbx.ExecutionID, LifecycleID: sbx.LifecycleID, ReuseSlot: s.cfg.ReuseSlots}, grpc.WaitForReady(true))
	if err != nil {
		return err
	}
	if !released.Released {
		return fmt.Errorf("slot %s release is unconfirmed", sbx.CurrentSlotID)
	}
	if !s.cfg.ReuseSlots && s.cfg.Replenisher != nil {
		return s.cfg.Replenisher.DeleteTaintedPod(ctx, sbx.CarrierPodNamespace, sbx.CarrierPodName, released.PodUID)
	}
	return nil
}

type checkpointMode int

const (
	checkpointCaptureIfMissing checkpointMode = iota
	checkpointRecoverOnly
)

// Upgrade recovery may find a published row from before per-execution claims.
func (s *Server) capturedSnapshot(ctx context.Context, id, owner, source, bootstrap string, kind protocol.SnapshotKind) (*store.SnapshotRecord, error) {
	snap, err := s.cfg.Meta.GetSnapshot(ctx, id)
	if err != nil {
		return nil, err
	}
	if owner == "" {
		owner = localTenant
	}
	if snap.Kind != kind || snap.SourceSandboxID != source || snap.BootstrapToken != bootstrap || (snap.OwnerBound && snap.TenantID != owner) {
		return nil, store.ErrSnapshotExists
	}
	return snap, nil
}

func (s *Server) captureSandbox(ctx context.Context, sbx *store.SandboxRecord, route *protocol.RouteRecord, newSnapID string, kind protocol.SnapshotKind, mode checkpointMode) (*store.SnapshotRecord, error) {
	prep := &protocol.PrepareCheckpointRequest{
		SandboxID:        sbx.SandboxID,
		ExecutionID:      sbx.ExecutionID,
		LifecycleID:      sbx.LifecycleID,
		TemplateID:       sbx.TemplateID,
		BaseImage:        sbx.BaseImage,
		SlotID:           sbx.CurrentSlotID,
		PodNamespace:     sbx.CarrierPodNamespace,
		PodName:          sbx.CarrierPodName,
		TargetSnapshotID: newSnapID,
		ParentSnapshotID: sbx.ActiveSnapshotID,
		Kind:             kind,
		BootstrapToken:   sbx.BootstrapToken,
	}
	return s.withSnapshotClaim(ctx, prep, sbx.TenantID, func(c store.SnapshotCapture) (*store.SnapshotRecord, error) {
		if route == nil {
			var err error
			route, err = s.routeForExecution(ctx, sbx)
			if err != nil {
				return nil, err
			}
		}
		prep.PodIP = route.PodIP
		return s.publishCheckpoint(ctx, prep, c, route.NodeID, route.NodeIP, route.NodeGRPCAddr, route.NodeGRPCAddr, mode, checkpointDefaults{tier: sbx.Tier, egressPolicy: sbx.EgressPolicy})
	})
}

func (s *Server) withSnapshotClaim(ctx context.Context, prep *protocol.PrepareCheckpointRequest, owner string, publish func(store.SnapshotCapture) (*store.SnapshotRecord, error)) (*store.SnapshotRecord, error) {
	releaseSnapshots, err := s.cfg.Meta.LockSnapshotSet(ctx, false)
	if err != nil {
		return nil, err
	}
	defer releaseSnapshots()
	if owner == "" {
		owner = localTenant
	}
	capture := store.SnapshotCapture{SnapshotID: prep.TargetSnapshotID, SourceID: prep.SandboxID, TenantID: owner, LifecycleID: prep.LifecycleID, ExecutionID: prep.ExecutionID, SlotID: prep.SlotID, Kind: prep.Kind}
	published, err := s.cfg.Meta.ClaimSnapshot(ctx, capture)
	if err != nil {
		return nil, err
	}
	if published {
		snap, err := s.capturedSnapshot(ctx, capture.SnapshotID, owner, prep.SandboxID, prep.BootstrapToken, prep.Kind)
		if errors.Is(err, store.ErrNotFound) || (err == nil && prep.Kind == protocol.SnapshotKindPersistent && snap.Superseded) {
			return nil, store.ErrSnapshotExists
		}
		return snap, err
	}
	return publish(capture)
}

type checkpointDefaults struct {
	tier         string
	egressPolicy *protocol.EgressPolicy
}

func (s *Server) publishCheckpoint(ctx context.Context, prep *protocol.PrepareCheckpointRequest, capture store.SnapshotCapture, nodeID, nodeIP, grpcAddr, peerAddr string, mode checkpointMode, defaults checkpointDefaults) (*store.SnapshotRecord, error) {
	nodeClient, err := s.nodeClient(ctx, nodeID, grpcAddr)
	if err != nil {
		return nil, err
	}
	newSnapID := prep.TargetSnapshotID
	query := &protocol.GetLatestSnapshotResultRequest{SnapshotID: newSnapID, Expected: prep}
	snapRes, err := nodeClient.GetLatestSnapshotResult(ctx, query)
	if err != nil {
		return nil, err
	}
	if !snapRes.Found {
		if mode == checkpointRecoverOnly {
			return nil, nil
		}
		if _, err := nodeClient.PrepareCheckpoint(ctx, prep); err != nil {
			return nil, err
		}

		kubeletPort := s.lookupNodeKubeletPort(ctx, nodeID)
		if _, err := s.cfg.Kubelet.CheckpointContainer(ctx, nodeIP, kubeletPort,
			prep.PodNamespace, prep.PodName, protocol.ContainerNameSandbox, 60); err != nil {
			return nil, err
		}

		snapRes, err = nodeClient.GetLatestSnapshotResult(ctx, query)
		if err != nil {
			return nil, fmt.Errorf("fetch snapshot %s: %w", newSnapID, err)
		}
		if !snapRes.Found {
			return nil, fmt.Errorf("snapshot %s is unavailable", newSnapID)
		}

	}

	if defaults.tier == "" {
		defaults.tier = protocol.DefaultCarrierTier
	}
	snapRec := &store.SnapshotRecord{
		CarrierTier:       defaults.tier,
		EgressPolicy:      defaults.egressPolicy.Clone(),
		SnapshotID:        newSnapID,
		TenantID:          capture.TenantID,
		Kind:              prep.Kind,
		TemplateID:        prep.TemplateID,
		SourceSandboxID:   prep.SandboxID,
		SourceExecutionID: capture.ExecutionID,
		ParentSnapshotID:  prep.ParentSnapshotID,
		BaseImage:         prep.BaseImage,
		ManifestURI:       snapRes.ManifestURI,
		OriginNodeID:      nodeID,
		OriginPeerAddr:    peerAddr,
		TotalMemoryBytes:  snapRes.Manifest.PagesImgTotalSize,
		DirtyMemoryBytes:  snapRes.Manifest.DirtyMemoryBytes,
		DirtyChunks:       snapRes.Manifest.DirtyChunkCount,
		ReusedChunks:      snapRes.Manifest.ReusedChunkCount,
		BootstrapToken:    prep.BootstrapToken,
		Fingerprint:       snapRes.Manifest.Fingerprint,
	}
	snapRec.ManifestDigest, err = snapRes.Manifest.CheckpointDigest()
	if err != nil {
		return nil, err
	}
	if err := snapRec.ValidateManifest(&snapRes.Manifest); err != nil {
		return nil, err
	}
	var event store.WebhookBuilder
	if prep.Kind == protocol.SnapshotKindPersistent {
		event = recordEvent("sandbox.snapshot.created", snapRec, publicSnapshot)
	}
	if err := s.cfg.Meta.PublishSnapshot(ctx, capture, snapRec, event); err != nil {
		return nil, err
	}
	if event != nil {
		s.wakeWebhookWorker()
	}
	return snapRec, nil
}

// ResumeSandbox wakes a SUSPENDED sandbox on OriginNode (L2 NVMe hit) or cross-node (L3 ArenaFS + P2P)
// under a strictly incremented ExecutionID fence.
func (s *Server) ResumeSandbox(ctx context.Context, sandboxID string) (*store.SandboxRecord, error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "apiserver.resume_sandbox",
		attribute.String(telemetry.AttrSandboxID, sandboxID),
	)
	var retErr error
	defer func() { telemetry.EndSpan(span, retErr) }()

	lock, err := s.lockActivation(ctx, sandboxID)
	if err != nil {
		if errors.Is(err, store.ErrTransitionLocked) {
			if _, lookupErr := s.sandbox(ctx, sandboxID); lookupErr != nil {
				return nil, lookupErr
			}
		}
		return nil, err
	}
	defer lock.close()

	sbx, err := s.sandbox(ctx, sandboxID)
	if err != nil {
		retErr = err
		return nil, err
	}
	if sbx.State == store.SandboxStateRunning {
		return s.replaySandbox(ctx, sbx)
	}

	if sbx.State == store.SandboxStateCreating || sbx.State == store.SandboxStateResuming {
		return s.advanceActivation(ctx, sbx, lock)
	}
	if sbx.State != store.SandboxStateSuspended || sbx.PendingFork != nil {
		return nil, store.ErrTransitionLocked
	}
	if err := s.finishSuspendRelease(ctx, sbx); err != nil {
		return nil, err
	}

	sbx.State = store.SandboxStateResuming
	sbx.ExecutionID++
	sbx.LifecycleID = "life-" + randHex(6)
	if err := s.cfg.Meta.SaveSandbox(ctx, sbx); err != nil {
		return nil, err
	}
	return s.advanceActivation(ctx, sbx, lock)
}

// A retry can find RUNNING metadata after route publication failed.
func (s *Server) replaySandbox(ctx context.Context, sb *store.SandboxRecord) (*store.SandboxRecord, error) {
	if sb.State == store.SandboxStateRunning {
		if err := s.ensureRunningRoute(ctx, sb); err != nil {
			return nil, err
		}
	}
	return sb, nil
}

func sameRouteExecution(r *protocol.RouteRecord, sb *store.SandboxRecord) bool {
	return r.SandboxID == sb.SandboxID && r.ExecutionID == sb.ExecutionID && r.LifecycleID == sb.LifecycleID && r.SlotID == sb.CurrentSlotID && r.NodeID == sb.CurrentNodeID
}

func matchesRunningRoute(r *protocol.RouteRecord, sb *store.SandboxRecord) bool {
	// Worker-published routes without a digest authorize through the API.
	return sameRouteExecution(r, sb) && r.PodIP == sb.PodIP &&
		(r.AccessDigest == "" || r.AccessDigest == protocol.AccessDigest(sb.AccessToken)) &&
		r.OwnerKey == store.OwnerKey(*r)
}

// Call with the lifecycle lock held. A newer or competing execution keeps its
// fence. A missing or obsolete route requires a direct check of the recorded guest.
func (s *Server) ensureRunningRoute(ctx context.Context, sbx *store.SandboxRecord) error {
	existing, err := s.cfg.Catalog.GetRoute(ctx, sbx.SandboxID)
	switch {
	case err == nil:
		if matchesRunningRoute(existing, sbx) {
			report, err := s.cfg.Catalog.ExecutionReport(ctx, *existing)
			if errors.Is(err, store.ErrNotFound) || (err == nil && report.State != store.OwnerReady) {
				return status.Error(codes.Unavailable, "worker has not confirmed route ownership")
			}
			return err
		}
		if existing.ExecutionID >= sbx.ExecutionID && !sameRouteExecution(existing, sbx) {
			return store.ErrStaleExecutionFence
		}
	case !errors.Is(err, store.ErrNotFound):
		return err
	}
	r, err := s.recordedExecutionRoute(ctx, sbx)
	if errors.Is(err, store.ErrNotFound) {
		return status.Error(codes.Unavailable, "worker heartbeat unavailable")
	}
	if err != nil {
		return err
	}
	health, err := s.ktdClient.Health(ctx, sbx.PodIP, sbx.AccessToken)
	if err != nil {
		return err
	}
	if health.SandboxID != sbx.SandboxID || health.ExecutionID != sbx.ExecutionID || (health.LifecycleID != "" && health.LifecycleID != sbx.LifecycleID) || !health.Healthy || health.Frozen {
		return store.ErrStaleExecutionFence
	}
	r.AccessDigest = protocol.AccessDigest(sbx.AccessToken)
	r.OwnerKey = store.OwnerKey(*r)
	return s.cfg.Catalog.PublishRoute(ctx, *r)
}

func (s *Server) routeForExecution(ctx context.Context, sbx *store.SandboxRecord) (*protocol.RouteRecord, error) {
	if existing, err := s.cfg.Catalog.GetRoute(ctx, sbx.SandboxID); err == nil {
		if !sameRouteExecution(existing, sbx) {
			return nil, store.ErrStaleExecutionFence
		}
		return existing, nil
	} else if !errors.Is(err, store.ErrNotFound) {
		return nil, err
	}
	if sbx.PodIP == "" || sbx.CurrentNodeID == "" {
		return nil, store.ErrNotFound
	}
	return s.recordedExecutionRoute(ctx, sbx)
}

func (s *Server) recordedExecutionRoute(ctx context.Context, sbx *store.SandboxRecord) (*protocol.RouteRecord, error) {
	nodes, err := s.cfg.Catalog.ListHealthyNodes(ctx)
	if err != nil {
		return nil, err
	}
	var nodeIP, grpcAddr string
	for _, n := range nodes {
		if n.NodeID == sbx.CurrentNodeID {
			nodeIP = n.NodeIP
			grpcAddr = n.GRPCAddr
			break
		}
	}
	if grpcAddr == "" {
		return nil, store.ErrNotFound
	}
	route := &protocol.RouteRecord{
		SandboxID:      sbx.SandboxID,
		ExecutionID:    sbx.ExecutionID,
		LifecycleID:    sbx.LifecycleID,
		NodeID:         sbx.CurrentNodeID,
		NodeIP:         nodeIP,
		NodeGRPCAddr:   grpcAddr,
		SlotID:         sbx.CurrentSlotID,
		CarrierPodName: sbx.CarrierPodName,
		PodNamespace:   sbx.CarrierPodNamespace,
		PodIP:          sbx.PodIP,
		StartedAt:      time.Now().UTC(),
	}
	return route, nil
}

func (s *Server) DeleteSandbox(ctx context.Context, sandboxID string) error {
	_, err := s.deleteSandbox(ctx, sandboxID)
	return err
}

func (s *Server) deleteSandbox(ctx context.Context, sandboxID string) (bool, error) {
	unlock, err := s.lockExecution(ctx, sandboxID)
	if errors.Is(err, store.ErrTransitionLocked) {
		// Only a tenant that can see this sandbox may observe a busy lifecycle.
		if _, lookupErr := s.sandbox(ctx, sandboxID); lookupErr != nil {
			if errors.Is(lookupErr, store.ErrNotFound) {
				return false, nil
			}
			return false, lookupErr
		}
	}
	if err != nil {
		return false, err
	}
	defer unlock()
	sbx, err := s.sandbox(ctx, sandboxID)
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if sbx.PendingFork != nil && sbx.State != store.SandboxStateFailed {
		return false, store.ErrTransitionLocked
	}
	observed := *sbx
	if sbx.State != store.SandboxStateDeleting {
		sbx.State = store.SandboxStateDeleting
		if err := s.cfg.Meta.SaveSandbox(ctx, sbx); err != nil {
			return false, err
		}
	}
	if err := s.finishDelete(ctx, sbx, &observed); err != nil {
		return false, err
	}
	return true, nil
}

// finishDelete runs with the lifecycle lock and can replay a node release receipt.
func (s *Server) finishDelete(ctx context.Context, sbx, observed *store.SandboxRecord) error {
	if err := s.releaseForDeletion(ctx, sbx); err != nil {
		return err
	}
	event, err := store.NewWebhookEvent("sandbox.deleted", publicSandbox(observed))
	if err != nil {
		return err
	}
	added, err := s.cfg.Meta.DeleteSandboxWithEvent(ctx, sbx.SandboxID, event)
	if added {
		s.wakeWebhookWorker()
	}
	return err
}

func (s *Server) releaseForDeletion(ctx context.Context, sbx *store.SandboxRecord) error {
	if sbx.PendingPlacement != nil {
		if sbx.PendingPlacement.HydrationStarted {
			if err := s.cfg.Catalog.FinishReservation(ctx, sbx.LifecycleID, false); err != nil {
				return err
			}
			return s.releasePendingPlacement(ctx, sbx)
		}
		return s.cfg.Catalog.FinishReservation(ctx, sbx.LifecycleID, true)
	}
	if err := s.cfg.Catalog.FinishReservation(ctx, sbx.LifecycleID, sbx.CurrentSlotID == ""); err != nil {
		return err
	}
	if sbx.CurrentSlotID != "" {
		if err := s.cfg.Catalog.DrainRoute(ctx, protocol.RouteRecord{SandboxID: sbx.SandboxID, SlotID: sbx.CurrentSlotID, ExecutionID: sbx.ExecutionID, LifecycleID: sbx.LifecycleID}, sbx.PlacementWriter); err != nil {
			return err
		}
		if err := s.releaseExecution(ctx, sbx); err != nil {
			return err
		}
	}
	return s.supersedeDeleteSnapshots(ctx, sbx)
}

func (s *Server) supersedeDeleteSnapshots(ctx context.Context, sbx *store.SandboxRecord) error {
	candidates := []struct {
		id   string
		kind protocol.SnapshotKind
	}{
		{id: sbx.ActiveSnapshotID, kind: protocol.SnapshotKindSessionSuspend},
		{id: sbx.PendingSnapshotID, kind: protocol.SnapshotKindSessionSuspend},
	}
	if sbx.PendingFork != nil {
		candidates = append(candidates, struct {
			id   string
			kind protocol.SnapshotKind
		}{id: sbx.PendingFork.SnapshotID, kind: protocol.SnapshotKindLiveFork})
	}
	seen := make(map[string]struct{}, len(candidates))
	for _, candidate := range candidates {
		if candidate.id == "" {
			continue
		}
		if _, ok := seen[candidate.id]; ok {
			continue
		}
		seen[candidate.id] = struct{}{}
		snap, err := s.cfg.Meta.GetSnapshot(ctx, candidate.id)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if snap.Kind == candidate.kind {
			if err := s.cfg.Meta.MarkSnapshotSuperseded(ctx, candidate.id); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Server) releasePendingPlacement(ctx context.Context, sbx *store.SandboxRecord) error {
	p := sbx.PendingPlacement
	if p == nil {
		return nil
	}
	node, err := s.nodeClient(ctx, p.Slot.NodeID, p.Slot.NodeGRPCAddr)
	if err != nil {
		return err
	}
	releaseCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	released, err := node.ReleaseSlot(releaseCtx, &protocol.ReleaseSlotRequest{
		SlotID: p.Slot.SlotID, SandboxID: sbx.SandboxID, PodUID: p.Slot.PodUID,
		ExecutionID: sbx.ExecutionID, LifecycleID: sbx.LifecycleID, ReuseSlot: s.cfg.ReuseSlots,
	}, grpc.WaitForReady(true))
	if err != nil {
		return err
	}
	if !released.Released {
		return fmt.Errorf("slot %s release is unconfirmed", p.Slot.SlotID)
	}
	if !s.cfg.ReuseSlots && s.cfg.Replenisher != nil {
		return s.cfg.Replenisher.DeleteTaintedPod(ctx, p.Slot.PodNamespace, p.Slot.PodName, released.PodUID)
	}
	return nil
}

// StartBackgroundWorkers dispatches queued webhooks and runs lifecycle reconciliation and GC.
func (s *Server) StartBackgroundWorkers(ctx context.Context, sweepInterval time.Duration) {
	for range cap(s.webhookWake) {
		go s.runWebhookWorker(ctx)
	}
	if sweepInterval <= 0 {
		sweepInterval = 5 * time.Second
	}
	go func() {
		ticker := time.NewTicker(sweepInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.RunEvictionAndGCSweep(ctx)
			}
		}
	}()
}

func (s *Server) RunEvictionAndGCSweep(ctx context.Context) {
	release, leader, err := s.cfg.Meta.TryLeader(ctx, protocol.LeaderEvictor)
	if err != nil || !leader {
		return
	}
	defer release()

	if err := s.cfg.Meta.PruneSandboxDeleteReceipts(ctx); err != nil && ctx.Err() == nil {
		log.Printf("prune expired sandbox deletion receipts: %v", err)
	}
	s.reconcileTemplateBuilds(ctx)
	now := time.Now().UTC()
	running, err := s.cfg.Meta.ListSandboxesToSweep(ctx)
	if err == nil {
		for _, sbx := range running {
			if sbx.State == store.SandboxStateDeleting {
				s.reconcileDelete(ctx, &sbx)
				continue
			}
			if sbx.State == store.SandboxStateFailed {
				s.reconcileFailed(ctx, &sbx)
				continue
			}
			if sbx.State == store.SandboxStateResuming || sbx.State == store.SandboxStateCreating {
				_, _ = s.resumePending(ctx, &sbx)
				continue
			}
			if s.reconcileSandbox(ctx, &sbx) {
				continue
			}
			if sbx.PendingPersistentSnapshotID != "" {
				_, err := s.createPersistentSnapshot(ctx, sbx.SandboxID, sbx.PendingPersistentSnapshotID, sbx.LifecycleID)
				if err != nil && !errors.Is(err, store.ErrStaleExecutionFence) && !errors.Is(err, store.ErrTransitionLocked) {
					log.Printf("reconcile persistent snapshot %q: %v", sbx.PendingPersistentSnapshotID, err)
				}
				continue
			}
			if sbx.PendingFork != nil {
				_, _ = s.prepareFork(ctx, sbx.SandboxID, nil, sbx.PendingFork.OperationID)
				continue
			}
			if sbx.State == store.SandboxStateSuspending || sbx.State == store.SandboxStateSuspended {
				_, _ = s.suspendSandbox(ctx, sbx.SandboxID, &sbx)
				continue
			}
			if sbx.IdleTimeoutSeconds <= 0 {
				continue
			}
			if n, _ := s.cfg.Catalog.Inflight(ctx, sbx.SandboxID); n > 0 {
				continue
			}
			lastActive, ok, _ := s.cfg.Catalog.GetLastActive(ctx, sbx.SandboxID)
			if !ok {
				lastActive = sbx.UpdatedAt
			}
			if now.Sub(lastActive) >= time.Duration(sbx.IdleTimeoutSeconds)*time.Second {
				_, _ = s.suspendSandbox(ctx, sbx.SandboxID, &sbx)
			}
		}
	}

	s.reconcileForkEvents(ctx)
	if err := s.collectSnapshots(ctx); err != nil {
		log.Printf("snapshot GC: %v", err)
	}
}

func (s *Server) reconcileDelete(ctx context.Context, observed *store.SandboxRecord) {
	unlock, err := s.lockExecution(ctx, observed.SandboxID)
	if err != nil {
		return
	}
	defer unlock()
	current, err := s.cfg.Meta.GetSandbox(ctx, observed.SandboxID)
	if err == nil && current.State == store.SandboxStateDeleting && current.LifecycleID == observed.LifecycleID && current.ExecutionID == observed.ExecutionID {
		if err := s.finishDelete(ctx, current, current); err != nil {
			log.Printf("reconcile delete %s: %v", current.SandboxID, err)
		}
	}
}

func (s *Server) reconcileFailed(ctx context.Context, observed *store.SandboxRecord) {
	unlock, err := s.lockExecution(ctx, observed.SandboxID)
	if err != nil {
		return
	}
	defer unlock()
	current, err := s.cfg.Meta.GetSandbox(ctx, observed.SandboxID)
	if err != nil || current.State != store.SandboxStateFailed || current.ExecutionID != observed.ExecutionID || current.LifecycleID != observed.LifecycleID {
		return
	}
	if current.PendingPlacement != nil {
		if current.PendingPlacement.HydrationStarted {
			if err := s.releasePendingPlacement(ctx, current); err != nil {
				log.Printf("reconcile failed placement %s: %v", current.SandboxID, err)
				return
			}
		} else if err := s.cfg.Catalog.FinishReservation(ctx, current.LifecycleID, true); err != nil {
			log.Printf("return failed reservation %s: %v", current.SandboxID, err)
			return
		}
	} else if current.CurrentSlotID != "" {
		if err := s.releaseExecution(ctx, current); err != nil {
			log.Printf("release failed execution %s: %v", current.SandboxID, err)
			return
		}
	}
	current.PendingPlacement = nil
	current.CurrentNodeID = ""
	current.CurrentSlotID = ""
	current.CarrierPodNamespace = ""
	current.CarrierPodName = ""
	current.PodIP = ""
	current.PoolAllocation = ""
	if err := s.cfg.Meta.SaveSandbox(ctx, current); err != nil {
		log.Printf("persist released failed sandbox %s: %v", current.SandboxID, err)
	}
}

func (s *Server) reconcileSandbox(ctx context.Context, observed *store.SandboxRecord) bool {
	if observed.CurrentSlotID == "" || (observed.State != store.SandboxStateRunning && observed.State != store.SandboxStateSuspending) {
		return false
	}
	r := protocol.RouteRecord{SandboxID: observed.SandboxID, SlotID: observed.CurrentSlotID, ExecutionID: observed.ExecutionID, LifecycleID: observed.LifecycleID, NodeID: observed.CurrentNodeID}
	report, err := s.cfg.Catalog.ExecutionReport(ctx, r)
	if err != nil {
		return false
	}
	switch report.State {
	case store.OwnerReady:
		if observed.State != store.SandboxStateRunning {
			return false
		}
		if existing, err := s.cfg.Catalog.GetRoute(ctx, observed.SandboxID); err == nil && matchesRunningRoute(existing, observed) {
			return false
		}
	case store.OwnerFailed:
	default:
		return true
	}
	unlock, err := s.lockExecution(ctx, observed.SandboxID)
	if err != nil {
		return true
	}
	defer unlock()
	sb, err := s.cfg.Meta.GetSandbox(ctx, observed.SandboxID)
	if err != nil || sb.ExecutionID != r.ExecutionID || sb.LifecycleID != r.LifecycleID || sb.CurrentSlotID != r.SlotID || sb.CurrentNodeID != r.NodeID || sb.State != observed.State {
		return true
	}
	if report.State == store.OwnerReady {
		if err := s.ensureRunningRoute(ctx, sb); err != nil {
			log.Printf("repair route for %s: %v", sb.SandboxID, err)
		}
		return false
	}
	var pendingID string
	var kind protocol.SnapshotKind
	if sb.State == store.SandboxStateSuspending {
		pendingID, kind = sb.PendingSnapshotID, protocol.SnapshotKindSessionSuspend
	} else if sb.PendingPersistentSnapshotID != "" {
		pendingID, kind = sb.PendingPersistentSnapshotID, protocol.SnapshotKindPersistent
	} else if sb.PendingFork != nil {
		pendingID, kind = sb.PendingFork.SnapshotID, protocol.SnapshotKindLiveFork
	}
	if pendingID != "" {
		snapshot, err := s.recoverPendingCheckpoint(ctx, sb, pendingID, kind)
		if err != nil {
			log.Printf("recover checkpoint %q for sandbox %q: %v", pendingID, sb.SandboxID, err)
			return true
		}
		if snapshot != nil {
			if sb.State == store.SandboxStateSuspending {
				route, routeErr := s.routeForExecution(ctx, sb)
				if routeErr != nil {
					log.Printf("recover route for suspended sandbox %q: %v", sb.SandboxID, routeErr)
					return true
				}
				if commitErr := s.commitSuspendedSnapshot(ctx, sb, snapshot, route.NodeID); commitErr != nil {
					log.Printf("commit recovered suspend for sandbox %q: %v", sb.SandboxID, commitErr)
					return true
				}
			}
			return false
		}
	}
	sb.PendingPersistentSnapshotID = ""
	sb.State, sb.FailureReason = store.SandboxStateFailed, report.Reason
	if err := s.cfg.Meta.SaveSandbox(ctx, sb); err != nil {
		log.Printf("persist recovery failure for %s: %v", sb.SandboxID, err)
	} else {
		log.Printf("sandbox recovery failed sandbox=%q execution=%d detail=%q", sb.SandboxID, sb.ExecutionID, report.Reason)
	}
	return true
}

// A lost runtime may have completed the checkpoint before its owner went away.
// Consult the original node's durable result without asking kubelet to capture again.
func (s *Server) recoverPendingCheckpoint(ctx context.Context, sb *store.SandboxRecord, id string, kind protocol.SnapshotKind) (*store.SnapshotRecord, error) {
	if snapshot, err := s.capturedSnapshot(ctx, id, sb.TenantID, sb.SandboxID, sb.BootstrapToken, kind); !errors.Is(err, store.ErrNotFound) {
		return snapshot, err
	}
	route, err := s.routeForExecution(ctx, sb)
	if err != nil {
		return nil, err
	}
	return s.captureSandbox(ctx, sb, route, id, kind, checkpointRecoverOnly)
}

func (s *Server) collectSnapshots(ctx context.Context) error {
	if s.cfg.CAS == nil {
		return nil
	}
	candidates, err := s.cfg.Meta.ListGCandidateSnapshots(ctx)
	if err != nil || len(candidates) == 0 {
		return err
	}
	release, err := s.cfg.Meta.LockSnapshotSet(ctx, true)
	if err != nil {
		return err
	}
	defer release()
	if pending, err := s.cfg.Meta.UnpublishedSnapshot(ctx); err != nil {
		return err
	} else if pending != "" {
		return fmt.Errorf("snapshot %s awaits publication", pending)
	}
	// A publisher may have added references while the collector waited.
	candidates, err = s.cfg.Meta.ListGCandidateSnapshots(ctx)
	if err != nil || len(candidates) == 0 {
		return err
	}
	doomed := make(map[string]bool, len(candidates))
	for _, snap := range candidates {
		doomed[snap.SnapshotID] = true
	}
	remaining, err := s.cfg.Meta.ListAllSnapshots(ctx)
	if err != nil {
		return err
	}
	live := map[string]bool{}
	for _, snap := range remaining {
		if doomed[snap.SnapshotID] {
			continue
		}
		mf, err := s.gcManifest(ctx, snap)
		if err != nil {
			return err
		}
		for _, ch := range mf.Chunks {
			if !ch.ZeroChunk {
				live[ch.Blake3Hash] = true
			}
		}
	}
	for _, snap := range candidates {
		mf, err := s.gcManifest(ctx, snap)
		if err != nil && !errors.Is(err, storage.ErrObjectNotFound) {
			return err
		}
		if mf != nil {
			for _, ch := range mf.Chunks {
				if ch.ZeroChunk || live[ch.Blake3Hash] {
					continue
				}
				if err := s.cfg.CAS.DeleteBlob(ctx, storage.ChunkKey(ch.Blake3Hash)); err != nil {
					return err
				}
			}
		}
		// Deletions are idempotent. Keep the manifest and candidate row until
		// their dependent objects are gone so an interrupted sweep can retry.
		for _, name := range []string{protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.RootfsUpperTar, protocol.ManifestFileName} {
			if err := s.cfg.CAS.DeleteBlob(ctx, storage.ArtifactKey(snap.SnapshotID, name)); err != nil {
				return err
			}
		}
		if err := s.cfg.Meta.DeleteSnapshot(ctx, snap.SnapshotID); err != nil {
			return err
		}
	}
	if local, ok := s.cfg.CAS.(*storage.LocalFSBackend); ok {
		hashes, err := local.ListLocalChunkHashes()
		if err != nil {
			return err
		}
		for _, h := range hashes {
			if !live[h] {
				if err := local.DeleteBlob(ctx, storage.ChunkKey(h)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (s *Server) gcManifest(ctx context.Context, snap store.SnapshotRecord) (*protocol.SnapshotManifest, error) {
	if !protocol.ValidSnapshotID(snap.SnapshotID) {
		return nil, fmt.Errorf("invalid snapshot ID in metadata")
	}
	mf, err := s.cfg.CAS.GetManifest(ctx, snap.SnapshotID)
	if err != nil {
		return nil, fmt.Errorf("read manifest %s: %w", snap.SnapshotID, err)
	}
	if err := snap.ValidateManifest(mf); err != nil {
		return nil, err
	}
	return mf, nil
}

func (s *Server) broadcastL1Prewarm(ctx context.Context, snapshotID string) {
	snapshot, err := s.cfg.Meta.GetSnapshot(ctx, snapshotID)
	if err != nil {
		return
	}
	nodes, err := s.cfg.Catalog.ListHealthyNodes(ctx)
	if err != nil {
		return
	}
	for _, n := range nodes {
		if nc, cErr := s.nodeClient(ctx, n.NodeID, n.GRPCAddr); cErr == nil {
			_, _ = nc.PrewarmTemplate(ctx, &protocol.PrewarmTemplateRequest{
				SnapshotID: snapshotID, ManifestDigest: snapshot.ManifestDigest,
				PinInTmpfs: true,
			})
		}
	}
}

func (s *Server) lookupNodeKubeletPort(ctx context.Context, nodeID string) int {
	nodes, _ := s.cfg.Catalog.ListHealthyNodes(ctx)
	for _, n := range nodes {
		if n.NodeID == nodeID && n.KubeletPort > 0 {
			return n.KubeletPort
		}
	}
	return 10250
}

type workerEndpoint struct{ node, address string }

func (s *Server) nodeClient(ctx context.Context, node, addr string) (*protocol.NodeControlClient, error) {
	cc, err := s.nodeConnection(node, addr)
	if err != nil {
		return nil, err
	}
	if cc.GetState() != connectivity.Ready {
		// A heartbeat may outlive a daemon. Bound the reconnect wait independently
		// of the subsequent hydrate or checkpoint, which can legitimately run longer.
		wait, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		for {
			state := cc.GetState()
			if state == connectivity.Ready {
				break
			}
			if state == connectivity.Idle {
				cc.Connect()
			}
			if state == connectivity.Shutdown || !cc.WaitForStateChange(wait, state) {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return nil, status.Error(codes.Unavailable, "worker RPC is unavailable")
			}
		}
	}
	return protocol.NewNodeControlClient(cc), nil
}

func (s *Server) nodeConnection(node, addr string) (*grpc.ClientConn, error) {
	s.nodeConnMu.Lock()
	defer s.nodeConnMu.Unlock()
	target := workerEndpoint{node: node, address: addr}
	if cc, ok := s.nodeConns[target]; ok {
		return cc, nil
	}
	creds, err := s.cfg.NodeRPC.ClientCredentials(node)
	if err != nil {
		return nil, err
	}
	retry := backoff.DefaultConfig
	retry.MaxDelay = 2 * time.Second
	cc, err := grpc.NewClient(addr,
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: retry, MinConnectTimeout: 5 * time.Second}),
		grpc.WithTransportCredentials(creds),
		grpc.WithUnaryInterceptor(telemetry.UnaryClientInterceptor("kontinue-apiserver")),
		grpc.WithStreamInterceptor(telemetry.StreamClientInterceptor("kontinue-apiserver")),
	)
	if err != nil {
		return nil, err
	}
	s.nodeConns[target] = cc
	return cc, nil
}

func randHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
