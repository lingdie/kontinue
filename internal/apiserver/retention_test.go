package apiserver

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/internal/storetest"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"google.golang.org/grpc"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type retirementNode struct {
	protocol.NodeControlServer
	replies chan *protocol.RetentionReview
}

func (n *retirementNode) ReviewRetention(_ context.Context, r *protocol.RetentionReview) (*protocol.RetentionReviewResponse, error) {
	n.replies <- r
	return &protocol.RetentionReviewResponse{Accepted: true}, nil
}

type unreadableReferences struct{ store.MetadataStore }

func (unreadableReferences) ListTemplates(context.Context) ([]store.TemplateRecord, error) {
	return nil, errors.New("unavailable")
}

func TestRetentionReviewProtectsAllOwners(t *testing.T) {
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db := store.NewMemoryMetadataStore()
	slot := protocol.CarrierSlot{SlotID: "reserved"}
	must(db.CreateSandbox(ctx, &store.SandboxRecord{TenantID: "other", SandboxID: "box", LifecycleID: "life", ExecutionID: 2, CurrentSlotID: "active", PendingPlacement: &store.ActivationPlacement{Slot: slot}}))
	must(db.CreateTemplate(ctx, &store.TemplateRecord{TenantID: "local", TemplateID: "tpl", Build: &store.TemplateBuild{Slot: slot, LifecycleID: "life"}}))
	for _, id := range []string{"gone", "live"} {
		must(storetest.PublishSnapshot(ctx, db, &store.SnapshotRecord{SnapshotID: id, TenantID: "owner", Kind: protocol.SnapshotKindGoldenTemplate, ManifestDigest: storetest.ManifestDigest, CarrierTier: "default", SourceExecutionID: 1}))
	}
	must(db.DeleteSnapshot(ctx, "gone"))
	var offline atomic.Bool
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() || r.URL.Path != "/api/v1/namespaces/pool/pods" || r.URL.RawQuery != "" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"kind":"PodList","apiVersion":"v1","items":[{"metadata":{"uid":"terminating","deletionTimestamp":"2026-01-02T00:00:00Z"}}]}`))
	}))
	defer kube.Close()
	replenisher := NewCarrierPoolReplenisher(kubernetes.NewForConfigOrDie(&rest.Config{Host: kube.URL}), nil, ReplenisherConfig{Namespace: "pool"})
	s := NewServer(ServerConfig{Meta: db, Catalog: store.NewMemoryRuntimeCatalog(), Replenisher: replenisher})
	defer s.Close()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	must(err)
	node := &retirementNode{replies: make(chan *protocol.RetentionReview, 1)}
	worker := grpc.NewServer()
	protocol.RegisterNodeControlServer(worker, node)
	go func() { _ = worker.Serve(lis) }()
	defer worker.Stop()
	receipt := func(slot, sandbox string, exec int64) protocol.ReleaseCandidate {
		key := (protocol.ReleaseSlotRequest{SlotID: slot, SandboxID: sandbox, ExecutionID: exec, LifecycleID: "life"}).ReleaseKey()
		return protocol.ReleaseCandidate{ReceiptKey: key, PodHash: protocol.PodUIDHash("gone")}
	}
	old := receipt("active", "box", 1)
	fence := protocol.ReleaseCandidate{PodHash: protocol.PodUIDHash("gone")}
	r := &protocol.RetentionReview{ID: strings.Repeat("a", 64), Snapshots: []string{"gone", "live", "never-published"}, Releases: []protocol.ReleaseCandidate{
		receipt("active", "box", 2), receipt("reserved", "box", 2), receipt("reserved", "builder-tpl", 1),
		{PodHash: protocol.PodUIDHash("terminating")}, old, fence,
	}}
	check := func(want ...protocol.ReleaseCandidate) {
		t.Helper()
		s.reviewRetention(ctx, []protocol.NodeHeartbeat{{NodeID: "worker", GRPCAddr: lis.Addr().String(), RetentionReview: r}})
		select {
		case got := <-node.replies:
			if got.ID != r.ID || !slices.Equal(got.Snapshots, []string{"gone"}) || !slices.Equal(got.Releases, want) {
				t.Fatalf("unexpected approval: %+v", got)
			}
		default:
			t.Fatal("review not delivered")
		}
	}
	check(old, fence)
	offline.Store(true)
	check()
	offline.Store(false)
	s.cfg.Meta = unreadableReferences{MetadataStore: db}
	check()
}
