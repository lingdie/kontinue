package hydrator

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"google.golang.org/grpc"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type retentionProbe struct {
	retentionRuntime
	storage.Backend
	onList, onGet func()
}

func (p *retentionProbe) ListPodSandbox(ctx context.Context, req *runtimeapi.ListPodSandboxRequest, opts ...grpc.CallOption) (*runtimeapi.ListPodSandboxResponse, error) {
	if p.onList != nil {
		p.onList()
	}
	return p.retentionRuntime.ListPodSandbox(ctx, req, opts...)
}

func (p *retentionProbe) GetManifest(context.Context, string) (*protocol.SnapshotManifest, error) {
	if p.onGet != nil {
		p.onGet()
	}
	return nil, storage.ErrObjectNotFound
}

func TestBusyRetention(t *testing.T) {
	for _, fault := range []string{
		"unrelated", "same-pod", "same-receipt", "last-checkpoint", "pending-parent", "pending-target",
		"missing-index", "missing-claim", "different-claim", "unknown-view", "replaced-view", "pending-write",
		"raw-capture", "staged", "preparing", "releasing", "locked", "during-cri", "during-storage",
	} {
		t.Run(fault, func(t *testing.T) {
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			ctx := t.Context()
			root := t.TempDir()
			cas := filepath.Join(root, "cas")
			views := filepath.Join(root, "views")
			probe := &retentionProbe{}
			manager, err := arena.NewManager(arena.ManagerConfig{L2CASDir: cas, ViewsDir: views, RemoteStore: probe})
			must(err)
			s := NewService(ServiceConfig{NodeID: "node", ScratchDir: filepath.Join(cas, "scratch"), Carriers: probe, Arena: manager})
			view := filepath.Join(views, "resident")
			must(os.Mkdir(view, 0700))
			info, err := os.Stat(view)
			must(err)
			stat := info.Sys().(*syscall.Stat_t)
			st := &activeSlotState{ownership: ownership{
				Version: 1, Phase: activeExecution, ContainerID: "kt-resident",
				SandboxID: "resident", ExecutionID: 1, LifecycleID: "current",
				Slot:   protocol.CarrierSlot{NodeID: "node", SlotID: "slot", PodUID: "live"},
				ViewID: "resident", ViewPath: view,
				View: &arena.ViewIdentity{Directory: arena.FileIdentity{Device: uint64(stat.Dev), Inode: stat.Ino}},
			}}
			s.activeSlots[st.Slot.SlotID], s.byContainer[st.ContainerID] = st, st
			must(s.journal.write(st.ownership, true))
			retired := filepath.Join(cas, "snapshots", "retired")
			must(os.MkdirAll(retired, 0700))
			req := &protocol.ReleaseSlotRequest{SandboxID: "old", SlotID: "old-slot", ExecutionID: 1, LifecycleID: "old", PodUID: "gone"}
			receipt, fence := s.journal.receipt(req), s.journal.retirement(req.PodUID)
			must(s.journal.recordRelease(receipt, &protocol.ReleaseSlotResponse{PodUID: req.PodUID, Released: true, Tainted: true}))
			old := time.Now().Add(-2 * releaseGrace)
			must(os.Chtimes(receipt, old, old))
			must(os.Chtimes(fence, old, old))
			var cursor arena.RetentionCursor
			sample := func() int {
				t.Helper()
				report, batch, err := (arena.Budget{MaxInodes: 1}).InspectRetention(ctx, root, "", &cursor)
				must(err)
				if !report.Busy || !report.OverBudget || report.CaptureCandidates.Inodes != 0 || report.CacheCandidates.Inodes != 0 {
					t.Fatal("busy worker became eligible for page eviction")
				}
				n, err := s.ReclaimRetired(ctx, batch)
				must(err)
				return n
			}
			if sample() != 0 {
				t.Fatal("retired without approval")
			}
			review := s.RetentionReview()
			if review == nil || len(review.Releases) != 2 || len(review.Snapshots) != 1 {
				t.Fatal("unrelated work blocked proposal")
			}
			reply, err := s.ReviewRetention(ctx, review)
			must(err)
			if !reply.Accepted {
				t.Fatal("approval rejected")
			}

			// Introduce new references after approval. A stale review must
			// never override the next scan or the proofs after external I/O.
			var want []string
			switch fault {
			case "unrelated":
				want = []string{receipt, fence, retired}
			case "same-pod":
				st.Slot.PodUID = req.PodUID
				want = []string{retired}
			case "same-receipt":
				delete(s.activeSlots, st.Slot.SlotID)
				st.Slot.SlotID, st.SandboxID, st.LifecycleID = req.SlotID, req.SandboxID, req.LifecycleID
				s.activeSlots[st.Slot.SlotID] = st
				must(s.journal.remove("slot"))
				want = []string{fence, retired}
			case "last-checkpoint":
				st.LastCheckpoint = &checkpointReceipt{}
				st.LastCheckpoint.Result.Manifest.SnapshotID = "retired"
				want = []string{receipt, fence}
			case "pending-parent", "pending-target", "during-storage":
				prepare := func() {
					s.mu.Lock()
					defer s.mu.Unlock()
					pending := &protocol.PrepareCheckpointRequest{TargetSnapshotID: "retired"}
					if fault == "pending-parent" {
						pending.TargetSnapshotID, pending.ParentSnapshotID = "next", "retired"
					}
					s.pendingCkpt[st.ContainerID] = pending
				}
				if fault == "during-storage" {
					probe.onGet = prepare
				} else {
					prepare()
				}
				want = []string{receipt, fence}
			case "missing-index":
				delete(s.byContainer, st.ContainerID)
			case "unknown-view":
				must(os.Mkdir(filepath.Join(views, "other"), 0700))
			case "replaced-view":
				must(os.Rename(view, filepath.Join(root, "original")))
				must(os.Mkdir(view, 0700))
			case "pending-write":
				must(os.WriteFile(filepath.Join(string(s.journal), ".pending-owner"), nil, 0600))
			case "raw-capture":
				must(os.MkdirAll(filepath.Join(s.cfg.ScratchDir, "raw-captures", "unknown"), 0700))
			case "staged":
				st.StagedCheckpoint = &checkpointReceipt{}
			case "preparing":
				st.Phase = preparing
			case "releasing":
				st.Phase = releasing
			case "locked":
				st.releaseMu.Lock()
				defer st.releaseMu.Unlock()
			case "during-cri":
				probe.onList = func() {
					s.mu.Lock()
					defer s.mu.Unlock()
					delete(s.byContainer, st.ContainerID)
				}
			}
			must(s.journal.write(st.ownership, false))
			switch fault {
			case "missing-claim":
				must(s.journal.remove(st.Slot.SlotID))
			case "different-claim":
				next := st.ownership
				next.SandboxID = "impostor"
				must(s.journal.write(next, false))
			}
			if n := sample(); n != len(want) {
				t.Fatalf("removed %d entries, want %d", n, len(want))
			}
			for _, path := range want {
				if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("expected %s to be gone: %v", filepath.Base(path), err)
				}
			}
			_, err = os.Stat(view)
			must(err)
		})
	}
}
