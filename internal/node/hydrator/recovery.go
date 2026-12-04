package hydrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

const lost ownershipPhase = "lost"
const retryingVolumeMount ownershipPhase = "retrying-volume-mount"
const retryingPageMount ownershipPhase = "retrying-page-mount"
const interruptedActivationRecoveryTimeout = 30 * time.Second

var errInstanceLost = errors.New("runsc instance is unavailable")
var errWrongOwner = errors.New("runsc instance identity does not match")
var errInitUnconfirmed = errors.New("interrupted HeldInit could not be confirmed")

func validInstanceID(id string) bool {
	return strings.HasPrefix(id, "kt-") && filepath.Base(id) == id
}

type runtimeInspector interface {
	inspectInstance(context.Context, ownership) error
	waitRestore(context.Context, string) error
}

func (d *GVisorSandboxDriver) runtimeQuery(ctx context.Context, args ...string) *exec.Cmd {
	cmd := d.hostCommand(ctx, d.cfg.RunscWrapperBin, append([]string{"--root=" + d.cfg.RunscStateRoot}, args...)...)
	// The wrapper starts runsc as a child. Cancel the entire query on timeout.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != syscall.ESRCH {
			return err
		}
		return os.ErrProcessDone
	}
	return cmd
}

// runsc reports success after its background MemoryFile loader finishes. A
// restored sandbox can then continue without its original FUSE pages file.
func (d *GVisorSandboxDriver) waitRestore(ctx context.Context, containerID string) error {
	if err := d.runtimeQuery(ctx, "wait", "--restore", containerID).Run(); err != nil {
		return fmt.Errorf("confirm runsc memory restore: %w", err)
	}
	return nil
}

type bundleIdentity struct {
	ContainerID, SlotID, PodUID, SandboxID, LifecycleID, ViewPath string
	ExecutionID                                                   int64
}

func (d *GVisorSandboxDriver) inspectInstance(ctx context.Context, o ownership) error {
	bundle := filepath.Join(d.cfg.BundlesDir, o.ContainerID)
	// A successful list distinguishes a missing ID from a failed runtime query.
	out, err := d.runtimeQuery(ctx, "list", "--quiet").Output()
	if err != nil {
		return fmt.Errorf("list runsc instances: %w", err)
	}
	found := false
	for _, id := range strings.Fields(string(out)) {
		if id == o.ContainerID {
			found = true
			break
		}
	}
	var actual bundleIdentity
	data, err := os.ReadFile(filepath.Join(bundle, "owner.json"))
	if !found && errors.Is(err, os.ErrNotExist) {
		if _, e := os.Lstat(bundle); errors.Is(e, os.ErrNotExist) {
			return errInstanceLost
		}
	}
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, &actual); err != nil {
		return err
	}
	expected := bundleIdentity{ContainerID: o.ContainerID, SlotID: o.Slot.SlotID, PodUID: o.Slot.PodUID, SandboxID: o.SandboxID, ExecutionID: o.ExecutionID, LifecycleID: o.LifecycleID, ViewPath: o.ViewPath}
	if expected != actual {
		return errWrongOwner
	}

	if !found {
		return errInstanceLost
	}
	out, err = d.runtimeQuery(ctx, "state", o.ContainerID).Output()
	if err != nil {
		return fmt.Errorf("inspect runsc state: %w", err)
	}
	var state struct {
		ID, Status, Bundle string
		Pid                int
	}
	if err := json.Unmarshal(out, &state); err != nil {
		return err
	}
	if state.ID != o.ContainerID || state.Bundle != bundle {
		return errWrongOwner
	}
	if state.Status == "stopped" {
		return errInstanceLost
	}
	if state.Status != "running" || state.Pid <= 0 {
		return fmt.Errorf("runsc state %s", state.Status)
	}
	return nil
}

// Recover reserves every durable claim before discovery or RPCs start. Temporary
// inspection failures stay reserved and are retried without mutating the guest.
// The returned channel closes once all claims settle or the worker shuts down.
func (s *Service) Recover(ctx context.Context) (<-chan struct{}, error) {
	if s.cfg.Routes != nil {
		if err := s.cfg.Routes.BeginNodeRecovery(ctx, s.cfg.NodeID); err != nil {
			return nil, err
		}
	}
	claims, err := s.journal.load(s.cfg.NodeID)
	if err != nil {
		return nil, err
	}
	if err := s.recoverPreparedGuests(ctx, claims); err != nil {
		return nil, err
	}
	if s.cfg.Arena != nil {
		claimed := make(map[string]bool, len(claims))
		for _, claim := range claims {
			claimed[claim.ViewID] = true
		}
		if err := s.cfg.Arena.RecoverActivationPins(claimed); err != nil {
			return nil, fmt.Errorf("recover activation pins: %w", err)
		}
	}
	var pending []*activeSlotState
	for _, o := range claims {
		st := &activeSlotState{ownership: o, restored: true}
		s.activeSlots[o.Slot.SlotID] = st
		if r := o.LastCheckpoint; r != nil {
			s.results[r.Result.Manifest.SnapshotID] = r
		}
		pending = append(pending, st)
	}
	// Withdraw all old routes before the first potentially slow runsc or guest probe.
	for _, st := range pending {
		if err := s.report(ctx, st, store.OwnerChecking); err != nil {
			return nil, err
		}
	}
	// Run independent claims concurrently so a blocked runtime query cannot
	// delay serving other sandboxes. Each claimed Carrier remains reserved.
	var wg sync.WaitGroup
	for _, st := range pending {
		wg.Go(func() { s.reconcileUntilSettled(ctx, st) })
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	return done, nil
}

func (s *Service) reconcileUntilSettled(ctx context.Context, st *activeSlotState) {
	for s.recoveryLimit.Acquire(ctx, 1) == nil {
		attempt, cancel := context.WithTimeout(ctx, 4*time.Second)
		err := s.reconcile(attempt, st)
		cancel()
		s.recoveryLimit.Release(1)
		if err == nil || ctx.Err() != nil {
			return
		}
		log.Printf("reconcile slot %s: %v", st.Slot.SlotID, err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func (s *Service) reconcile(ctx context.Context, st *activeSlotState) error {
	st.releaseMu.Lock()
	defer st.releaseMu.Unlock()
	s.mu.Lock()
	current := s.activeSlots[st.Slot.SlotID] == st
	s.mu.Unlock()
	if !current {
		return nil
	}
	if st.Phase == retryingVolumeMount || st.Phase == retryingPageMount {
		return s.retryUnstartedMount(ctx, st)
	}
	if st.Phase == lost {
		return s.report(ctx, st, store.OwnerFailed)
	}
	if st.Phase == releasing {
		if err := s.report(ctx, st, store.OwnerChecking); err != nil {
			return err
		}
		return s.finishInterruptedRelease(ctx, st)
	}
	if st.Phase == preparing && st.recoveryDeadline.IsZero() {
		st.recoveryDeadline = time.Now().Add(interruptedActivationRecoveryTimeout)
	}
	err := s.checkRecoveredGuest(ctx, st)
	if err == nil {
		err = s.mapSlot(ctx, st)
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return ctx.Err()
	}
	if errors.Is(err, errInstanceLost) || errors.Is(err, errWrongOwner) || errors.Is(err, arena.ErrViewLost) || errors.Is(err, errInitUnconfirmed) ||
		(err != nil && st.Phase == preparing && !time.Now().Before(st.recoveryDeadline)) {
		next := st.ownership
		next.Phase = lost
		next.FailureReason = err.Error()
		if e := s.journal.write(next, false); e != nil {
			return e
		}
		st.Phase, st.FailureReason = next.Phase, next.FailureReason
		return s.report(ctx, st, store.OwnerFailed)
	}
	if err != nil {
		return err
	}
	if st.Phase == preparing {
		result := st.Activation
		if result == nil {
			// Older journals recorded identity, but not the reply diagnostics.
			result = &protocol.ActivateSlotResponse{SandboxID: st.SandboxID, ExecutionID: st.ExecutionID, ContainerID: st.ContainerID, PodIP: st.KtdEndpoint}
		}
		if err := s.commitActivation(st, result); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.byContainer[st.ContainerID] = st
	s.mu.Unlock()
	if err := s.report(ctx, st, store.OwnerReady); err != nil {
		return err
	}
	log.Printf("adopted slot %s sandbox %s generation %d runsc %s", st.Slot.SlotID, st.SandboxID, st.ExecutionID, st.ContainerID)
	return nil
}

// Mount preparation failed before HeldInit. Persist the cleanup intent and
// release only this attempt. The API still owns the Carrier reservation.
func (s *Service) retryUnstartedMount(ctx context.Context, st *activeSlotState) error {
	s.mu.Lock()
	current := s.activeSlots[st.Slot.SlotID] == st
	s.mu.Unlock()
	if !current {
		return nil
	}
	if err := s.journal.write(st.ownership, false); err != nil {
		return err
	}
	if st.restored {
		inspector, ok := s.cfg.Driver.(runtimeInspector)
		if !ok {
			return errors.New("cannot verify mount activation ownership")
		}
		if err := inspector.inspectInstance(ctx, st.ownership); err != nil && !errors.Is(err, errInstanceLost) {
			return err
		}
	}
	if err := s.releaseExecutionResources(ctx, st); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.journal.remove(st.Slot.SlotID); err != nil {
		return err
	}
	delete(s.activeSlots, st.Slot.SlotID)
	return nil
}

func (s *Service) checkRecoveredGuest(ctx context.Context, st *activeSlotState) error {
	if st.Phase == preparing {
		host, _, err := net.SplitHostPort(st.KtdEndpoint)
		ip := net.ParseIP(st.Slot.PodIP)
		if s.cfg.Carriers == nil || st.Slot.PodUID == "" || st.Slot.PodSandboxID == "" || err != nil || ip == nil || !ip.Equal(net.ParseIP(host)) {
			return fmt.Errorf("%w: missing or mismatched Carrier identity", errInitUnconfirmed)
		}
	} else if st.Phase != activeExecution {
		return fmt.Errorf("cannot recover ownership phase %q", st.Phase)
	}
	inspector, ok := s.cfg.Driver.(runtimeInspector)
	if !ok {
		return errors.New("driver does not support ownership inspection")
	}
	if err := inspector.inspectInstance(ctx, st.ownership); err != nil {
		return err
	}
	if s.cfg.Carriers != nil {
		if err := s.confirmCarrier(ctx, st.Slot); err != nil {
			return err
		}
	}
	if st.ViewID != "" {
		var err error
		if st.View != nil && st.View.PageServerID != "" {
			// A stopped pager can leave a mounted FUSE directory with blocked
			// lookups. Query runsc under the recovery deadline in that case.
			if _, probeErr := s.cfg.Arena.PageServerInstance(ctx); probeErr != nil {
				err = arena.ErrArenaFSServerExited
			}
		}
		if err == nil {
			err = s.cfg.Arena.AdoptView(st.ViewID, st.ViewPath, st.View)
		}
		if errors.Is(err, arena.ErrArenaFSServerExited) {
			// Keep the original mount identity for explicit, fenced cleanup.
			// A failed or timed-out probe keeps the route withdrawn. The next
			// inspection detects a dead runtime if loading its pages failed.
			err = inspector.waitRestore(ctx, st.ContainerID)
			st.pagesLoaded = err == nil
		}
		if err != nil {
			return err
		}
	}
	h, err := s.cfg.KtdClient.Health(ctx, st.KtdEndpoint, "")
	if err != nil {
		return err
	}
	if !h.Healthy {
		return errors.New("guest is not healthy")
	}
	sameExecution := h.SandboxID == st.SandboxID && h.ExecutionID == st.ExecutionID && (h.LifecycleID == "" || h.LifecycleID == st.LifecycleID)
	if st.View != nil && st.View.ArenaFS && (h.LifecycleID == "" || h.LifecycleID != st.LifecycleID) {
		return errWrongOwner
	}
	if st.Phase == preparing && (!sameExecution || !h.Initialized || h.LifecycleID == "") {
		return fmt.Errorf("%w: guest does not report the initialized execution", errInitUnconfirmed)
	}
	if !sameExecution {
		return errWrongOwner
	}
	if !h.Initialized {
		return errors.New("guest is not ready")
	}
	return nil
}

// The guest health probe uses a routable Pod IP. Verify its CRI sandbox
// before probing so IP reuse cannot turn a different guest into the owner.
func (s *Service) confirmCarrier(ctx context.Context, slot protocol.CarrierSlot) error {
	if s.cfg.Carriers == nil {
		return errors.New("CRI Carrier status is unavailable")
	}
	resp, err := s.cfg.Carriers.PodSandboxStatus(ctx, &runtimeapi.PodSandboxStatusRequest{PodSandboxId: slot.PodSandboxID, Verbose: true})
	if status.Code(err) == codes.NotFound {
		return fmt.Errorf("%w: carrier disappeared", errInstanceLost)
	}
	if err != nil {
		return err
	}
	carrier := resp.Status
	if carrier == nil || carrier.Metadata == nil || carrier.Network == nil {
		return fmt.Errorf("incomplete CRI carrier status")
	}
	if carrier.Id != slot.PodSandboxID || carrier.Metadata.Uid != slot.PodUID || carrier.Network.Ip != slot.PodIP || carrier.Metadata.Namespace != slot.PodNamespace || carrier.Metadata.Name != slot.PodName {
		return errWrongOwner
	}
	if carrier.State != runtimeapi.PodSandboxState_SANDBOX_READY {
		return fmt.Errorf("CRI carrier is not ready")
	}
	netns := extractNetNSPath(resp.Info)
	if netns == "" {
		return fmt.Errorf("missing CRI network namespace")
	}
	if netns != slot.NetNSPath {
		return errWrongOwner
	}
	return nil
}

func (o ownership) route(cfg ServiceConfig) protocol.RouteRecord {
	return protocol.RouteRecord{SandboxID: o.SandboxID, ExecutionID: o.ExecutionID, LifecycleID: o.LifecycleID, SlotID: o.Slot.SlotID,
		NodeID: cfg.NodeID, NodeIP: cfg.NodeIP, NodeGRPCAddr: cfg.NodeGRPCAddr, CarrierPodName: o.Slot.PodName,
		PodNamespace: o.Slot.PodNamespace, PodIP: ktdEndpointHost(o.KtdEndpoint, o.Slot.PodIP), StartedAt: time.Now().UTC()}
}

func (s *Service) report(ctx context.Context, st *activeSlotState, state string) error {
	if s.cfg.Routes == nil {
		return nil
	}
	return s.cfg.Routes.ReportExecution(ctx, st.route(s.cfg), store.ExecutionReport{State: state, Reason: st.FailureReason})
}

func (s *Service) RefreshOwnership(ctx context.Context, pager string) {
	s.mu.Lock()
	slots := make([]*activeSlotState, 0, len(s.activeSlots))
	for _, st := range s.activeSlots {
		slots = append(slots, st)
	}
	s.mu.Unlock()
	for _, st := range slots {
		// Checkpoints may run longer than the report TTL and deliberately drain
		// routing. A heartbeat must not wait on one slot before refreshing others.
		if !st.releaseMu.TryLock() {
			continue
		}
		s.mu.Lock()
		current := s.activeSlots[st.Slot.SlotID] == st
		verified := s.byContainer[st.ContainerID] == st
		s.mu.Unlock()
		// A paging process can exit while this controller keeps running.
		// Withdraw only its dependent routes and revalidate outside the
		// heartbeat so a slow sandbox cannot hold up unrelated leases.
		pagerChanged := verified && st.Phase == activeExecution && !st.pagesLoaded &&
			st.View != nil && st.View.PageServerID != "" && st.View.PageServerID != pager
		// Hydration holds releaseMu for the entire attempt. A preparing claim
		// observed here has already returned to its caller. Inspect it exactly
		// once, even if the original worker process is still running.
		recheck := current && (pagerChanged || (st.Phase == preparing && !st.restored))
		if recheck {
			s.mu.Lock()
			delete(s.byContainer, st.ContainerID)
			s.mu.Unlock()
			verified = false
			st.restored = true
		}
		if current {
			state := store.OwnerChecking
			if st.Phase == lost {
				state = store.OwnerFailed
			} else if st.Phase == activeExecution && verified {
				state = store.OwnerReady
			}
			if err := s.report(ctx, st, state); err != nil {
				log.Printf("refresh ownership for %s: %v", st.Slot.SlotID, err)
			}
		}
		if recheck {
			go s.reconcileUntilSettled(ctx, st)
		}
		st.releaseMu.Unlock()
	}
}
