package hydrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

type inspectingDriver struct {
	recordingDriver
	inspectErr error
	restoreErr error
	waitedFor  []string
	inspected  chan struct{}
}

func (d *inspectingDriver) inspectInstance(context.Context, ownership) error {
	if d.inspected != nil {
		select {
		case d.inspected <- struct{}{}:
		default:
		}
	}
	return d.inspectErr
}

func recoverAndWait(ctx context.Context, s *Service) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	done, err := s.Recover(ctx)
	if err != nil {
		return err
	}
	<-done
	return ctx.Err()
}

func (d *inspectingDriver) waitRestore(_ context.Context, containerID string) error {
	d.waitedFor = append(d.waitedFor, containerID)
	return d.restoreErr
}

type blockedRecoveryDriver struct {
	inspectingDriver
	entered chan string
	unblock chan struct{}
}

func (d *blockedRecoveryDriver) inspectInstance(ctx context.Context, o ownership) error {
	d.entered <- o.Slot.SlotID
	select {
	case <-d.unblock:
		return errInstanceLost
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestRecoveryReservesAllClaimsBeforeIndependentProbes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	d := &blockedRecoveryDriver{entered: make(chan string, 8), unblock: make(chan struct{})}
	catalog := store.NewMemoryRuntimeCatalog()
	s := NewService(ServiceConfig{NodeID: "worker", ScratchDir: t.TempDir(), Driver: d, Routes: catalog})
	var routes []protocol.RouteRecord
	for i := range 8 {
		id := fmt.Sprintf("box-%d", i)
		o := ownership{Version: 1, Phase: activeExecution, SandboxID: id, ExecutionID: 1, LifecycleID: id, ContainerID: "kt-" + id, Slot: protocol.CarrierSlot{NodeID: "worker", SlotID: id}}
		if err := s.journal.write(o, true); err != nil {
			t.Fatal(err)
		}
		r := o.route(s.cfg)
		if err := catalog.ReportExecution(ctx, r, store.ExecutionReport{State: store.OwnerReady}); err != nil {
			t.Fatal(err)
		}
		if err := catalog.PublishRoute(ctx, r); err != nil {
			t.Fatal(err)
		}
		routes = append(routes, r)
	}
	done, err := s.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); <-done }()
	if s.ActiveCount() != len(routes) {
		t.Fatal("worker started before reserving all Carriers")
	}
	for _, r := range routes {
		if _, err := catalog.GetRoute(ctx, r.SandboxID); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("old route still present: %v", err)
		}
		report, err := catalog.ExecutionReport(ctx, r)
		if err != nil || report.State != store.OwnerChecking {
			t.Fatalf("unverified execution available: %v, %v", report, err)
		}
	}
	next := func() string {
		t.Helper()
		select {
		case id := <-d.entered:
			return id
		case <-ctx.Done():
			t.Fatal("recovery probes failed to make progress")
			return ""
		}
	}
	for range 4 {
		next()
	}
	select {
	case <-d.entered:
		t.Fatal("more than four simultaneous runtime probes")
	case <-time.After(50 * time.Millisecond):
	}
	d.unblock <- struct{}{}
	next() // One free probe starts another claim while the other three are still blocked.
}

func TestRecoverArenaFSRequiresCompletedRestoreAndMatchingGuest(t *testing.T) {
	root := t.TempDir()
	m, err := arena.NewManager(arena.ManagerConfig{ViewsDir: root})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	guest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(protocol.HealthResponse{Healthy: true, Initialized: true, SandboxID: "box", ExecutionID: 3, LifecycleID: "life"})
	}))
	defer guest.Close()
	d := &inspectingDriver{restoreErr: context.DeadlineExceeded}
	s := NewService(ServiceConfig{ScratchDir: t.TempDir(), Driver: d, NodeID: "worker", Arena: m})
	st := &activeSlotState{restored: true, ownership: ownership{
		Version: 1, Phase: activeExecution, SandboxID: "box", ExecutionID: 3, LifecycleID: "life",
		ContainerID: "kt-original", KtdEndpoint: strings.TrimPrefix(guest.URL, "http://"),
		Slot: protocol.CarrierSlot{NodeID: "worker", SlotID: "slot"}, ViewID: "v", ViewPath: filepath.Join(root, "v"), View: &arena.ViewIdentity{ArenaFS: true},
	}}
	s.activeSlots["slot"] = st
	check := func(wantErr error, wantReady bool) {
		t.Helper()
		err := s.reconcile(t.Context(), st)
		if !errors.Is(err, wantErr) || (s.byContainer[st.ContainerID] == st) != wantReady || st.Phase != activeExecution {
			t.Fatalf("reconcile err=%v phase=%s ready=%t", err, st.Phase, s.byContainer[st.ContainerID] == st)
		}
	}
	check(context.DeadlineExceeded, false)
	d.restoreErr = nil
	check(nil, true)
	if len(d.waitedFor) != 2 || d.waitedFor[0] != "kt-original" || d.waitedFor[1] != "kt-original" {
		t.Fatal(d.waitedFor)
	}
	st.LifecycleID = "other"
	if err := s.checkRecoveredGuest(t.Context(), st); !errors.Is(err, errWrongOwner) {
		t.Fatalf("adopted a different guest after restore success: %v", err)
	}
	d.inspectErr = errWrongOwner
	before := len(d.waitedFor)
	if err := s.checkRecoveredGuest(t.Context(), st); !errors.Is(err, errWrongOwner) || before != len(d.waitedFor) {
		t.Fatalf("queried restore on foreign runtime: %v", err)
	}
}

func TestRecoverChecksRuntimeAndGuestBeforeCheckpointAndRelease(t *testing.T) {
	for _, tc := range []struct {
		name            string
		runtimeErr      error
		guestGeneration int64
		adopt           bool
	}{
		{"matching", nil, 3, true}, {"obsolete guest", nil, 4, false}, {"runtime gone", errInstanceLost, 3, false}, {"reassigned runtime", errWrongOwner, 3, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			guest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(protocol.HealthResponse{Healthy: true, Initialized: true, SandboxID: "box", ExecutionID: tc.guestGeneration})
			}))
			defer guest.Close()
			ctx := context.Background()
			d := &inspectingDriver{inspectErr: tc.runtimeErr}
			s := NewService(ServiceConfig{ScratchDir: t.TempDir(), Driver: d, NodeID: "worker"})
			o := ownership{Version: 1, Phase: activeExecution, Slot: protocol.CarrierSlot{NodeID: "worker", SlotID: "slot"}, SandboxID: "box", ExecutionID: 3, LifecycleID: "life", ContainerID: "kt-test", KtdEndpoint: strings.TrimPrefix(guest.URL, "http://")}
			if err := s.journal.write(o, true); err != nil {
				t.Fatal(err)
			}
			if err := recoverAndWait(ctx, s); err != nil {
				t.Fatal(err)
			}
			_, err := s.PrepareCheckpoint(ctx, &protocol.PrepareCheckpointRequest{SlotID: "slot", SandboxID: "box", ExecutionID: 3, LifecycleID: "life"})
			if (err == nil) != tc.adopt {
				t.Fatalf("checkpoint admission %v", err)
			}
			claims, err := s.journal.load("worker")
			if err != nil || len(claims) != 1 {
				t.Fatalf("claims=%v err=%v", claims, err)
			}
			if tc.adopt {
				if claims[0].Phase != activeExecution {
					t.Fatal(claims)
				}
				if _, err := s.ReleaseSlot(ctx, &protocol.ReleaseSlotRequest{SlotID: "slot", SandboxID: "box", ExecutionID: 3}); err != nil || len(d.stopped) != 1 {
					t.Fatalf("release %v stops %v", err, d.stopped)
				}
			} else if claims[0].Phase != lost || claims[0].FailureReason == "" || len(d.stopped) > 0 {
				t.Fatal(claims)
			}
			if errors.Is(tc.runtimeErr, errWrongOwner) {
				if _, err := s.ReleaseSlot(ctx, &protocol.ReleaseSlotRequest{SlotID: "slot", SandboxID: "box", ExecutionID: 3}); !errors.Is(err, errWrongOwner) || len(d.stopped) > 0 {
					t.Fatalf("deleted conflicting runtime: %v", err)
				}
			}
		})
	}
}

func TestRecoverAbortedVolumeActivation(t *testing.T) {
	for _, foreign := range []bool{false, true} {
		d := &inspectingDriver{inspectErr: errInstanceLost, inspected: make(chan struct{}, 1)}
		if foreign {
			d.inspectErr = errWrongOwner
		}
		s := NewService(ServiceConfig{ScratchDir: t.TempDir(), Driver: d, NodeID: "worker"})
		o := ownership{Version: 1, Phase: retryingVolumeMount, Slot: protocol.CarrierSlot{NodeID: "worker", SlotID: "slot", PodUID: "pod"}, SandboxID: "box", ExecutionID: 3, LifecycleID: "life", ContainerID: "kt-attempt"}
		if err := s.journal.write(o, true); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done, err := s.Recover(ctx)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if foreign {
			<-d.inspected
			cancel()
		}
		<-done
		cancel()
		claims, err := s.journal.load("worker")
		if err != nil {
			t.Fatal(err)
		}
		if foreign {
			if len(claims) != 1 || len(d.stopped) != 0 {
				t.Fatal("aborted activation released a different owner")
			}
		} else if len(claims) != 0 || len(d.stopped) != 1 || d.stopped[0] != o.ContainerID {
			t.Fatalf("failed to clear unstarted attempt: claims=%d stops=%v", len(claims), d.stopped)
		}
		receipt, err := s.journal.previousRelease(&protocol.ReleaseSlotRequest{SlotID: "slot", SandboxID: "box", ExecutionID: 3, LifecycleID: "life"})
		if err != nil || receipt.Released {
			t.Fatalf("aborting attempt retired original activation: released=%t err=%v", receipt.Released, err)
		}
	}
}
