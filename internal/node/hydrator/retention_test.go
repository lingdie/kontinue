package hydrator

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type retentionRuntime struct {
	activationCarrier
	pod *runtimeapi.PodSandbox
	err error
}

func (r *retentionRuntime) ListPodSandbox(_ context.Context, req *runtimeapi.ListPodSandboxRequest, _ ...grpc.CallOption) (*runtimeapi.ListPodSandboxResponse, error) {
	if req.Filter != nil {
		return nil, errors.New("filtered inventory")
	}
	list := &runtimeapi.ListPodSandboxResponse{}
	if r.pod != nil {
		list.Items = append(list.Items, r.pod)
	}
	return list, r.err
}

func TestReleaseRetention(t *testing.T) {
	for _, fault := range []string{"approved", "recent", "live", "incomplete", "offline", "replaced", "claim", "busy", "denied", "unknown", "expired", "restart", "corrupt", "link", "missing-uid"} {
		t.Run(fault, func(t *testing.T) {
			ctx := t.Context()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			root := t.TempDir()
			must(os.MkdirAll(filepath.Join(root, "cas", "scratch"), 0700))
			must(os.Mkdir(filepath.Join(root, "views"), 0700))
			rt := &retentionRuntime{}
			cfg := ServiceConfig{ScratchDir: filepath.Join(root, "cas", "scratch"), Carriers: rt, Driver: &activationDriver{}}
			s := NewService(cfg)
			req := &protocol.ReleaseSlotRequest{SandboxID: "box", SlotID: "slot", LifecycleID: "l", ExecutionID: 1, PodUID: "gone"}
			receipt := s.journal.receipt(req)
			fence := s.journal.retirement(req.PodUID)
			response := &protocol.ReleaseSlotResponse{PodUID: req.PodUID, Released: true, Tainted: true}
			must(s.journal.recordRelease(receipt, response))
			if fault == "missing-uid" {
				must(s.journal.persist(receipt, protocol.ReleaseSlotResponse{Released: true}, false))
			}
			if fault == "corrupt" {
				must(os.WriteFile(receipt, []byte("null\n"), 0600))
			}
			if fault == "link" {
				must(os.Link(receipt, filepath.Join(root, "other")))
			}
			old := time.Now().Add(-2 * releaseGrace)
			if fault != "recent" {
				for _, name := range []string{fence, receipt} {
					must(os.Chtimes(name, old, old))
				}
			}
			cursor := &arena.RetentionCursor{}
			sample := func() (int, error) {
				_, batch, err := (arena.Budget{MaxInodes: 1000}).InspectRetention(ctx, root, "", cursor)
				must(err)
				return s.ReclaimRetired(ctx, batch)
			}
			n, err := sample()
			must(err)
			if n != 0 {
				t.Fatal("deleted before approval")
			}
			review := s.RetentionReview()
			if fault == "recent" {
				if review != nil {
					t.Fatal("recent release proposed")
				}
				return
			}
			if review == nil {
				t.Fatal("no proposal")
			}
			if fault == "missing-uid" || fault == "corrupt" || fault == "link" {
				if len(review.Releases) != 1 || review.Releases[0].ReceiptKey != "" {
					t.Fatal("untrusted receipt proposed")
				}
				return
			}
			if len(review.Releases) != 2 {
				t.Fatal("incomplete proposal")
			}
			approve := func(r *protocol.RetentionReview) bool {
				reply, err := s.ReviewRetention(ctx, r)
				must(err)
				return reply.Accepted
			}
			if approve(&protocol.RetentionReview{ID: review.ID, Releases: []protocol.ReleaseCandidate{{PodHash: strings.Repeat("a", 64)}}}) {
				t.Fatal("unproposed record approved")
			}
			switch fault {
			case "unknown", "expired", "restart":
				if fault == "expired" {
					s.retention.pending.deadline = time.Now().Add(-time.Second)
				}
				if fault == "restart" {
					s = NewService(cfg)
				}
				if fault == "unknown" {
					review = &protocol.RetentionReview{ID: strings.Repeat("b", 64)}
				}
				if approve(review) {
					t.Fatal("stale approval accepted")
				}
				return
			case "live":
				rt.pod = &runtimeapi.PodSandbox{State: runtimeapi.PodSandboxState_SANDBOX_NOTREADY, Metadata: &runtimeapi.PodSandboxMetadata{Uid: req.PodUID}}
			case "incomplete":
				rt.pod = &runtimeapi.PodSandbox{}
			case "offline":
				rt.err = errors.New("offline")
			case "replaced":
				must(s.journal.persist(receipt, response, false))
				must(s.journal.persist(fence, req.PodUID, false))
			case "busy":
				s.activeSlots["new"] = &activeSlotState{}
			case "claim":
				must(os.WriteFile(s.journal.path("slot"), []byte("{}"), 0600))
			case "denied":
				review = &protocol.RetentionReview{ID: review.ID}
			}
			if !approve(review) || approve(review) {
				t.Fatal("approval not single-use")
			}
			n, err = sample()
			if (err != nil) != (fault == "offline" || fault == "incomplete") {
				t.Fatal(err)
			}
			gone := fault == "approved"
			if (gone && n != 2) || (!gone && n != 0) {
				t.Fatalf("removed %d", n)
			}
			for _, name := range []string{receipt, fence} {
				if _, err := os.Stat(name); errors.Is(err, os.ErrNotExist) != gone {
					t.Fatalf("unexpected retirement: %v", err)
				}
			}
			if gone {
				_, err := s.ActivateSlot(ctx, &protocol.ActivateSlotRequest{SandboxID: req.SandboxID, ExecutionID: 1, LifecycleID: req.LifecycleID, RestoreMode: protocol.RestoreModeCold, Slot: protocol.CarrierSlot{SlotID: req.SlotID, PodUID: req.PodUID, PodSandboxID: "gone"}})
				if !errors.Is(err, errInstanceLost) || s.ActiveCount() != 0 {
					t.Fatal("delayed activation admitted", err)
				}
			}
		})
	}
}

func TestMalformedRetentionReview(t *testing.T) {
	s := NewService(ServiceConfig{ScratchDir: t.TempDir()})
	if _, err := s.ReviewRetention(t.Context(), &protocol.RetentionReview{ID: "bad"}); status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
}
