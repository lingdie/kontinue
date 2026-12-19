package hydrator

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// A busy node may retire unrelated files only if every durable claim has
// exactly one verified execution. This proof lives for one sampler tick.
type retentionOwners struct {
	slots                       []retentionSlot
	pods, receipts, checkpoints map[string]bool
}

type retentionSlot struct {
	state *activeSlotState
	claim ownership
}

func (s *Service) retentionOwners(ctx context.Context, batch *arena.RetentionBatch) *retentionOwners {
	owners := &retentionOwners{
		pods: make(map[string]bool), receipts: make(map[string]bool), checkpoints: make(map[string]bool),
	}
	s.mu.Lock()
	if len(s.activeSlots) != len(batch.Claims) || len(s.byContainer) != len(batch.Claims) {
		s.mu.Unlock()
		return nil
	}
	for id, st := range s.activeSlots {
		// Slot operations take releaseMu before s.mu. Never wait in reverse
		// order or hold either lock across journal, CRI or storage reads.
		if !st.releaseMu.TryLock() {
			s.mu.Unlock()
			return nil
		}
		claim := st.ownership
		st.releaseMu.Unlock()
		if id != claim.Slot.SlotID || s.byContainer[claim.ContainerID] != st || claim.Phase != activeExecution ||
			claim.StagedCheckpoint != nil || claim.Version != 1 || claim.Slot.NodeID != s.cfg.NodeID ||
			id == "" || claim.Slot.PodUID == "" || claim.SandboxID == "" || claim.ExecutionID <= 0 || !validInstanceID(claim.ContainerID) {
			s.mu.Unlock()
			return nil
		}
		owners.slots = append(owners.slots, retentionSlot{state: st, claim: claim})
	}
	s.mu.Unlock()

	views := make(map[string]*arena.ViewIdentity)
	for _, slot := range owners.slots {
		o := slot.claim
		info := batch.Claims[filepath.Base(s.journal.path(o.Slot.SlotID))]
		if ctx.Err() != nil || info == nil {
			return nil
		}
		// The journal writes immutable, canonical JSON by atomic rename.
		// Bound reads by the expected value, not an untrusted file size.
		expected, err := json.Marshal(o)
		if err != nil || info.Size() != int64(len(expected)+1) {
			return nil
		}
		raw, ok := s.journal.readEntry(info)
		if !ok || !bytes.Equal(raw, append(expected, '\n')) {
			return nil
		}
		if o.View != nil {
			if o.ViewID == "" || filepath.Base(o.ViewPath) != o.ViewID {
				return nil
			}
			if _, exists := views[o.ViewPath]; exists {
				return nil
			}
			views[o.ViewPath] = o.View
		} else if o.ViewID != "" || o.ViewPath != "" {
			return nil
		}
		req := protocol.ReleaseSlotRequest{SlotID: o.Slot.SlotID, SandboxID: o.SandboxID, ExecutionID: o.ExecutionID, LifecycleID: o.LifecycleID}
		owners.pods[protocol.PodUIDHash(o.Slot.PodUID)] = true
		owners.receipts[req.ReleaseKey()] = true
		if o.LastCheckpoint != nil {
			owners.checkpoints[o.LastCheckpoint.Result.Manifest.SnapshotID] = true
		}
	}
	if !batch.MatchViews(s.cfg.Arena, views) {
		return nil
	}
	return owners
}

// Recheck the index after slow external reads. A slot replacement, recovery,
// checkpoint or release in progress invalidates this pass.
func (s *Service) ownersCurrentLocked(owners *retentionOwners) bool {
	if len(s.activeSlots) != len(owners.slots) || len(s.byContainer) != len(owners.slots) {
		return false
	}
	for _, slot := range owners.slots {
		o, st := &slot.claim, slot.state
		if s.activeSlots[o.Slot.SlotID] != st || s.byContainer[o.ContainerID] != st || !st.releaseMu.TryLock() {
			return false
		}
		stable := st.Phase == activeExecution && st.Slot == o.Slot && st.StagedCheckpoint == nil && st.LastCheckpoint == o.LastCheckpoint
		st.releaseMu.Unlock()
		if !stable {
			return false
		}
	}
	return true
}

func (o *retentionOwners) protects(record protocol.ReleaseCandidate) bool {
	return o.pods[record.PodHash] || o.receipts[record.ReceiptKey]
}

func (s *Service) snapshotUnused(owners *retentionOwners, id string) bool {
	if !s.mu.TryLock() {
		return false
	}
	defer s.mu.Unlock()
	if owners.checkpoints[id] || s.results[id] != nil || !s.ownersCurrentLocked(owners) {
		return false
	}
	for _, req := range s.pendingCkpt {
		if id == req.TargetSnapshotID || id == req.ParentSnapshotID {
			return false
		}
	}
	return true
}
