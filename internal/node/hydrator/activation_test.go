package hydrator

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/config"
	"github.com/kontinue-sh/kontinue/internal/crishim"
	"github.com/kontinue-sh/kontinue/internal/egress"
	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type activationDriver struct {
	inspectingDriver
	endpoint string
	starts   atomic.Int32
}

type activationCarrier struct {
	runtimeapi.RuntimeServiceClient
	slot protocol.CarrierSlot
}

func (c activationCarrier) PodSandboxStatus(_ context.Context, req *runtimeapi.PodSandboxStatusRequest, _ ...grpc.CallOption) (*runtimeapi.PodSandboxStatusResponse, error) {
	if req.PodSandboxId != c.slot.PodSandboxID || !req.Verbose {
		return nil, status.Error(codes.NotFound, "unexpected Carrier query")
	}
	return &runtimeapi.PodSandboxStatusResponse{
		Status: &runtimeapi.PodSandboxStatus{
			Id: c.slot.PodSandboxID, State: runtimeapi.PodSandboxState_SANDBOX_READY,
			Metadata: &runtimeapi.PodSandboxMetadata{Uid: c.slot.PodUID, Name: c.slot.PodName, Namespace: c.slot.PodNamespace},
			Network:  &runtimeapi.PodSandboxNetworkStatus{Ip: c.slot.PodIP},
		},
		Info: map[string]string{"info": `{"pid":123}`},
	}, nil
}

func (d *activationDriver) SwapAndStartSandboxContainer(_ context.Context, o SwapContainerOptions) (string, string, error) {
	d.starts.Add(1)
	return o.ContainerID, d.endpoint, nil
}

func TestProtectedActivationRequiresVerifiedWorkerAndDistinctOwner(t *testing.T) {
	ctx := t.Context()
	s := NewService(ServiceConfig{ScratchDir: t.TempDir(), Driver: &activationDriver{}, Carriers: activationCarrier{}})
	req := &protocol.ActivateSlotRequest{SandboxID: "box", ExecutionID: 1, Slot: protocol.CarrierSlot{SlotID: "slot"}}
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	s.activeSlots["slot"] = &activeSlotState{ownership: ownership{RequestHash: fmt.Sprintf("%x", sha256.Sum256(raw))}}
	req.RequireEgressPolicy = true
	if _, err := s.ActivateSlot(ctx, req); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing tenant: %v", err)
	}
	req.EgressTenant = "owner"
	if _, err := s.ActivateSlot(ctx, req); status.Code(err) != codes.Unavailable {
		t.Fatalf("unconfigured worker: %v", err)
	}
	req.RequireEgressPolicy = false
	req.EgressPolicy = &protocol.EgressPolicy{Allow: []protocol.EgressRule{}}
	if _, err := s.ActivateSlot(ctx, req); status.Code(err) != codes.Unavailable {
		t.Fatalf("explicit sandbox policy requires enforcement: %v", err)
	}
	s.cfg.Driver = &GVisorSandboxDriver{cfg: GVisorDriverConfig{EgressPolicy: &config.ProjectedFile[egress.Profiles]{}}}
	if _, err := s.ActivateSlot(ctx, req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("protected replay adopted a legacy execution: %v", err)
	}
}

func TestReplayActivationAfterLostReplyAndDaemonReplacement(t *testing.T) {
	ctx := context.Background()
	var inits atomic.Int32
	scratch := t.TempDir()
	guest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == protocol.PathInternalInit {
			_, _ = io.Copy(io.Discard, r.Body)
			inits.Add(1)
			claims, err := ownershipJournal(filepath.Join(scratch, "ownership")).load("node")
			if err != nil || len(claims) != 1 || claims[0].Phase != preparing || claims[0].Activation == nil {
				t.Error("activation reply fields were not staged before HeldInit", err)
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		_, _ = io.WriteString(w, `{"healthy":true,"initialized":true,"sandboxId":"box","executionId":2}`)
	}))
	defer guest.Close()
	catalog := store.NewMemoryRuntimeCatalog()
	d := &activationDriver{endpoint: strings.TrimPrefix(guest.URL, "http://")}
	cfg := ServiceConfig{NodeID: "node", ScratchDir: scratch, Driver: d, Routes: catalog}
	s := NewService(cfg)
	req := &protocol.ActivateSlotRequest{Slot: protocol.CarrierSlot{SlotID: "slot", NodeID: "node"}, SandboxID: "box", ExecutionID: 2, LifecycleID: "life", AccessToken: "secret", BaseImage: "image", DeferRoutePublication: true}
	first, err := s.ActivateSlot(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.GetRoute(ctx, "box"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("uncommitted route: %v", err)
	}
	s = NewService(cfg)
	if err := recoverAndWait(ctx, s); err != nil {
		t.Fatal(err)
	}
	second, err := s.ActivateSlot(ctx, req)
	if err != nil || !reflect.DeepEqual(first, second) || inits.Load() != 1 || d.starts.Load() != 1 {
		t.Fatalf("replay %v, %v; starts=%d inits=%d", second, err, d.starts.Load(), inits.Load())
	}
	conflict := *req
	conflict.BaseImage = "other"
	if _, err := s.ActivateSlot(ctx, &conflict); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("conflicting arguments: %v", err)
	}
	if _, err := s.ReleaseSlot(ctx, &protocol.ReleaseSlotRequest{SlotID: "slot", SandboxID: "box", ExecutionID: 2, LifecycleID: "life"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ActivateSlot(ctx, req); status.Code(err) != codes.FailedPrecondition || d.starts.Load() != 1 {
		t.Fatalf("delayed hydrate after release: %v", err)
	}
}

func TestRecoverInterruptedActivation(t *testing.T) {
	for _, tc := range []struct {
		name, lifecycle, carrierUID      string
		initialized, expired, liveWorker bool
		wantReady                        bool
	}{
		{name: "original worker after lost HeldInit reply", lifecycle: "life", carrierUID: "uid", initialized: true, liveWorker: true, wantReady: true},
		{name: "original worker after failed start", lifecycle: "life", carrierUID: "uid", liveWorker: true},
		{name: "HeldInit completed", lifecycle: "life", carrierUID: "uid", initialized: true, wantReady: true},
		{name: "same execution number but wrong lifecycle", lifecycle: "other", carrierUID: "uid", initialized: true},
		{name: "legacy guest without lifecycle proof", carrierUID: "uid", initialized: true},
		{name: "Carrier replaced", lifecycle: "life", carrierUID: "replaced", initialized: true},
		{name: "guest not initialized", lifecycle: "life", carrierUID: "uid"},
		{name: "guest unreachable after recovery deadline", lifecycle: "life", carrierUID: "uid", expired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var healthCalls, otherCalls atomic.Int32
			guest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != protocol.PathInternalHealth {
					otherCalls.Add(1)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				healthCalls.Add(1)
				if tc.expired {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				_ = json.NewEncoder(w).Encode(protocol.HealthResponse{
					Healthy: true, Initialized: tc.initialized, SandboxID: "box", ExecutionID: 2, LifecycleID: tc.lifecycle,
				})
			}))
			defer guest.Close()
			endpoint := strings.TrimPrefix(guest.URL, "http://")
			ip, _, err := net.SplitHostPort(endpoint)
			if err != nil {
				t.Fatal(err)
			}
			slot := protocol.CarrierSlot{SlotID: "slot", NodeID: "node", PodNamespace: "ns", PodName: "carrier", PodSandboxID: "cri-id", PodUID: "uid", PodIP: ip, NetNSPath: "/proc/123/ns/net", NetworkReadyOnly: true}
			req := &protocol.ActivateSlotRequest{Slot: slot, SandboxID: "box", ExecutionID: 2, LifecycleID: "life", DeferRoutePublication: true}
			actualCarrier := slot
			actualCarrier.PodUID = tc.carrierUID
			driver := &activationDriver{endpoint: endpoint}
			catalog := store.NewMemoryRuntimeCatalog()
			s := NewService(ServiceConfig{NodeID: "node", ScratchDir: t.TempDir(), Driver: driver, Carriers: activationCarrier{slot: actualCarrier}, Routes: catalog})
			copiedBytes := int64(1024)
			staged := &protocol.ActivateSlotResponse{SandboxID: req.SandboxID, ExecutionID: req.ExecutionID, ContainerID: "kt-original", PodIP: endpoint, ArenaTier: "L2", RestoreMode: protocol.RestoreModeMemory, RestoreViewCopiedBytes: &copiedBytes}
			raw, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			claim := ownership{Version: 1, Phase: preparing, Slot: slot, SandboxID: req.SandboxID, ExecutionID: req.ExecutionID, LifecycleID: req.LifecycleID,
				ContainerID: staged.ContainerID, KtdEndpoint: endpoint, RequestHash: fmt.Sprintf("%x", sha256.Sum256(raw)), Activation: staged}
			if err := s.journal.write(claim, true); err != nil {
				t.Fatal(err)
			}
			if tc.expired {
				st := &activeSlotState{restored: true, ownership: claim, recoveryDeadline: time.Now()}
				s.activeSlots[slot.SlotID] = st
				if err := s.reconcile(ctx, st); err != nil {
					t.Fatalf("failed to record expired activation: %v", err)
				}
			} else if tc.liveWorker {
				st := &activeSlotState{ownership: claim}
				s.activeSlots[slot.SlotID] = st
				st.releaseMu.Lock()
				s.RefreshOwnership(ctx, "")
				if st.restored {
					t.Fatal("heartbeat started recovery during an active hydration")
				}
				st.releaseMu.Unlock()
				s.RefreshOwnership(ctx, "")
				deadline := time.Now().Add(5 * time.Second)
				for {
					report, err := catalog.ExecutionReport(ctx, claim.route(s.cfg))
					if err == nil && (report.State == store.OwnerReady || report.State == store.OwnerFailed) {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("heartbeat did not settle the interrupted activation")
					}
					time.Sleep(5 * time.Millisecond)
				}
			} else if err := recoverAndWait(ctx, s); err != nil {
				t.Fatal(err)
			}
			result, err := s.ActivateSlot(ctx, req)
			claims, loadErr := s.journal.load("node")
			if loadErr != nil || len(claims) != 1 {
				t.Fatalf("read recovered claim: %v %v", claims, loadErr)
			}
			report, reportErr := catalog.ExecutionReport(ctx, claim.route(s.cfg))
			if tc.wantReady {
				if err != nil || !reflect.DeepEqual(result, staged) || claims[0].Phase != activeExecution || !reflect.DeepEqual(claims[0].Activation, staged) || reportErr != nil || report.State != store.OwnerReady {
					t.Fatalf("activation was not recovered: result=%+v err=%v phase=%s report=%+v %v", result, err, claims[0].Phase, report, reportErr)
				}
			} else {
				if status.Code(err) != codes.FailedPrecondition || claims[0].Phase != lost || claims[0].FailureReason == "" || reportErr != nil || report.State != store.OwnerFailed {
					t.Fatalf("activation remained pending: result=%+v err=%v phase=%s report=%+v %v", result, err, claims[0].Phase, report, reportErr)
				}
			}
			if tc.carrierUID != slot.PodUID && healthCalls.Load() != 0 {
				t.Fatal("probed the guest on a replacement Carrier")
			}
			if driver.starts.Load() != 0 || otherCalls.Load() != 0 {
				t.Fatalf("recovery repeated activation: starts=%d guest mutations=%d", driver.starts.Load(), otherCalls.Load())
			}
			if _, err := catalog.GetRoute(ctx, claim.SandboxID); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("published a route before the API committed activation: %v", err)
			}
			if !tc.wantReady {
				response, err := s.ReleaseSlot(ctx, &protocol.ReleaseSlotRequest{SlotID: slot.SlotID, SandboxID: claim.SandboxID, ExecutionID: claim.ExecutionID, LifecycleID: claim.LifecycleID})
				if tc.carrierUID != slot.PodUID {
					if !errors.Is(err, errWrongOwner) || len(driver.stopped) != 0 {
						t.Fatalf("released a conflicting Carrier: response=%+v err=%v stops=%v", response, err, driver.stopped)
					}
				} else if err != nil || response == nil || !response.Released || !reflect.DeepEqual(driver.stopped, []string{claim.ContainerID}) {
					t.Fatalf("could not release the verified runtime: response=%+v err=%v stops=%v", response, err, driver.stopped)
				}
			}
		})
	}
}

func TestSlotMappingsReuseNodeSocket(t *testing.T) {
	// The socket name must fit sockaddr_un even with long platform test paths.
	dir, err := os.MkdirTemp("/tmp", "kt-shim-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "admin")
	socket, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	mapper := crishim.NewMapper()
	server := httptest.NewUnstartedServer(mapper.HTTPHandler())
	server.Listener.Close()
	server.Listener = socket
	var connections atomic.Int32
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	service := NewService(ServiceConfig{ScratchDir: t.TempDir(), ShimAdminURL: path})
	defer service.shimClient.CloseIdleConnections()
	for i := range 32 {
		pod, container := fmt.Sprintf("pod-%d", i), fmt.Sprintf("kt-%d", i)
		st := &activeSlotState{ownership: ownership{ContainerID: container, Slot: protocol.CarrierSlot{PodSandboxID: pod}}}
		if err := service.mapSlot(t.Context(), st); err != nil {
			t.Fatal(err)
		}
		if mapping, ok := mapper.LookupActive(container); !ok || mapping.PodSandboxID != pod {
			t.Fatal("missing mapping for", pod)
		}
	}
	if got := connections.Load(); got != 1 {
		t.Fatalf("32 sequential slot mappings opened %d sockets", got)
	}
}

func TestPinnedClaimIsRecoverableBeforeRuntimeStarts(t *testing.T) {
	ctx := t.Context()
	cfg := arena.ManagerConfig{L1TmpfsDir: t.TempDir(), L2CASDir: t.TempDir(), ViewsDir: t.TempDir()}
	manager, err := arena.NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	raw := t.TempDir()
	for _, name := range []string{protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.GVisorPagesImg} {
		if err := os.WriteFile(filepath.Join(raw, name), []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	fp := protocol.CompatibilityFingerprint{Architecture: "amd64", CPUProfileHash: "cpu", RunscVersion: "runsc version test"}
	mf, _, err := manager.IngestRawCheckpoint(ctx, arena.IngestOptions{SnapshotID: "pinned", Kind: protocol.SnapshotKindGoldenTemplate, RawCheckpointDir: raw, Fingerprint: fp})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.PrewarmToL1Tmpfs(ctx, mf); err != nil {
		t.Fatal(err)
	}
	digest, err := mf.CheckpointDigest()
	if err != nil {
		t.Fatal(err)
	}
	s := NewService(ServiceConfig{ScratchDir: t.TempDir(), NodeID: "node", Arena: manager, Fingerprint: fp, Driver: &GVisorSandboxDriver{}})
	req := &protocol.ActivateSlotRequest{Slot: protocol.CarrierSlot{SlotID: "slot", NodeID: "node", PodIP: "10.0.0.1"}, SandboxID: "box", ExecutionID: 1, LifecycleID: "life", SnapshotID: mf.SnapshotID, ManifestDigest: digest, BootstrapToken: "boot"}
	// The empty base image stops the real standalone driver before it creates a bundle.
	if _, err := s.ActivateSlot(ctx, req); err == nil || !strings.Contains(err.Error(), "baseImage is empty") {
		t.Fatalf("unexpected launch result: %v", err)
	}
	claims, err := s.journal.load("node")
	if err != nil || len(claims) != 1 {
		t.Fatalf("committed claims: %d, %v", len(claims), err)
	}
	c := claims[0]
	if c.Phase != preparing || c.Activation == nil || c.Activation.ContainerID != c.ContainerID || c.Activation.ArenaTier != arena.TierL1Tmpfs || c.Activation.PodIP != carrierGuestEndpoint(req.Slot.PodIP) || c.BootstrapToken != req.BootstrapToken || c.View == nil {
		t.Fatal("incomplete pre-launch ownership record")
	}
	replacement, err := arena.NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	if err := replacement.RecoverActivationPins(map[string]bool{c.ViewID: true}); err != nil {
		t.Fatal(err)
	}
	if err := replacement.AdoptView(c.ViewID, c.ViewPath, c.View); err != nil {
		t.Fatal(err)
	}
}
