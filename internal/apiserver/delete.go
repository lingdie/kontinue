package apiserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"

	"google.golang.org/grpc"
)

// Closing done publishes only a generation-scoped retry time. No
// authorization decision or deletion result transfers to a follower.
type deleteFlight struct {
	done    chan struct{}
	life    string
	retryAt time.Time
}

func (s *Server) DeleteSandbox(ctx context.Context, sandboxID string) error {
	_, err := s.deleteSandbox(ctx, sandboxID)
	return err
}

func (s *Server) deleteSandbox(ctx context.Context, sandboxID string) (bool, error) {
	var unlock func()
	var life string
	var absent bool
	var wait deleteWait
	// Only one local caller contends for the distributed lock. Followers
	// authenticate independently and pin the generation before waiting.
	// On completion, read again for absence, replacement or owner failure.
	observe := func() error {
		current, err := s.sandbox(ctx, sandboxID)
		if err != nil {
			absent = errors.Is(err, store.ErrNotFound)
			return err
		}
		if current.LifecycleID == "" || (life != "" && life != current.LifecycleID) {
			return store.ErrStaleExecutionFence
		}
		life = current.LifecycleID
		wait.joining = current.State == store.SandboxStateDeleting
		return nil
	}
	flight := &deleteFlight{done: make(chan struct{})}
	wait.start = time.Now()
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		other, loaded := s.deletes.LoadOrStore(sandboxID, flight)
		if !loaded {
			break
		}
		if err := observe(); err != nil {
			if absent {
				return false, nil
			}
			return false, err
		}
		// A follower can arrive before the owner persists Deleting.
		// Recheck once at the acquisition deadline, even for a remote
		// lock owner. Only the same authorized generation can switch to
		// the existing join budget, measured from the original start.
		prior := other.(*deleteFlight)
		for {
			expired := false
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-time.After(wait.remaining()):
				expired = true
			case <-prior.done:
			}
			joining := wait.joining
			if err := observe(); err != nil {
				if absent {
					return false, nil
				}
				return false, err
			}
			if !expired {
				if prior.life == life && !prior.retryAt.IsZero() {
					if err := wait.backoff(ctx, time.Until(prior.retryAt)); err != nil {
						return false, err
					}
				}
				break
			}
			if joining || !wait.joining || wait.remaining() <= 0 {
				return false, store.ErrTransitionLocked
			}
		}
	}
	defer func() { s.deletes.Delete(sandboxID); close(flight.done) }()
	err := wait.retry(ctx, "lock", func() error {
		var err error
		unlock, err = s.lockExecution(ctx, sandboxID)
		if errors.Is(err, store.ErrTransitionLocked) {
			if lookupErr := observe(); lookupErr != nil {
				return lookupErr
			}
		}
		return err
	})
	if !wait.retryAt.IsZero() && ctx.Err() == nil {
		flight.life, flight.retryAt = life, wait.retryAt
	}
	if absent {
		return false, nil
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
	if life != "" && life != sbx.LifecycleID {
		return false, store.ErrStaleExecutionFence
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
		return s.releasePendingPlacement(ctx, sbx)
	}
	if err := s.cfg.Catalog.FinishReservation(ctx, sbx.LifecycleID, sbx.CurrentSlotID == ""); err != nil {
		return err
	}
	if sbx.CurrentSlotID != "" {
		var wait deleteWait
		if err := wait.retry(ctx, "drain", func() error {
			return s.cfg.Catalog.DrainRoute(ctx, protocol.RouteRecord{
				SandboxID:   sbx.SandboxID,
				SlotID:      sbx.CurrentSlotID,
				ExecutionID: sbx.ExecutionID,
				LifecycleID: sbx.LifecycleID,
			}, sbx.PlacementWriter)
		}); err != nil {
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
		}{
			id:   sbx.PendingFork.SnapshotID,
			kind: protocol.SnapshotKindLiveFork,
		})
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
	// A persisted assignment may already be executing. Only the worker can release it.
	if err := s.cfg.Catalog.FinishReservation(ctx, sbx.LifecycleID, false); err != nil {
		return err
	}
	node, err := s.nodeClient(ctx, p.Slot.NodeID, p.Slot.NodeGRPCAddr)
	if err != nil {
		return err
	}
	releaseCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	released, err := node.ReleaseSlot(releaseCtx, &protocol.ReleaseSlotRequest{
		SlotID:      p.Slot.SlotID,
		SandboxID:   sbx.SandboxID,
		PodUID:      p.Slot.PodUID,
		ExecutionID: sbx.ExecutionID,
		LifecycleID: sbx.LifecycleID,
		ReuseSlot:   s.cfg.ReuseSlots,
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

// A duplicate DELETE can join an authenticated, same-generation deletion
// while its owner waits for a worker receipt. Never extend the drain itself.
type deleteWait struct {
	retryAt time.Time
	joining bool
	start   time.Time
}

func (w *deleteWait) remaining() time.Duration {
	budget := 200 * time.Millisecond
	if w.joining {
		budget = time.Second
	}
	return budget - time.Since(w.start)
}

// Retry only acquisition and the fenced drain. The gateway may finish its
// admission just after the caller receives the last response byte.
func (w *deleteWait) retry(ctx context.Context, stage string, attempt func() error) error {
	if w.start.IsZero() {
		w.start = time.Now()
	}
	for delay := 5 * time.Millisecond; ; delay = min(delay*2, 40*time.Millisecond) {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := attempt()
		if !errors.Is(err, store.ErrTransitionLocked) {
			return err
		}
		if delay == 5*time.Millisecond {
			slog.Info("DELETE contention", "stage", stage)
		}
		next := time.Now().Add(delay)
		if err := w.backoff(ctx, delay); err != nil {
			if errors.Is(err, store.ErrTransitionLocked) {
				w.retryAt = next
			}
			return err
		}
	}
}

// Keep the original caller's deadline even when continuing another
// local contender's exhausted retry schedule.
func (w *deleteWait) backoff(ctx context.Context, delay time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if max(delay, 0) > w.remaining() {
		return store.ErrTransitionLocked
	}
	if delay <= 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(delay):
		return nil
	}
}
