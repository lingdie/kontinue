package apiserver

import (
	"context"
	"errors"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Read ownership after proposals have been sampled. The API persists the
// assignment before issuing a worker RPC and keeps it until release commits.
// Neither a lost response nor a missing Kubernetes Pod ends that obligation.
func (s *Server) releaseReferences(ctx context.Context) (map[string]bool, error) {
	r := s.cfg.Replenisher
	if r == nil || r.kube == nil || r.cfg.Namespace == "" {
		return nil, errors.New("missing Carrier inventory")
	}
	pods, err := r.kube.CoreV1().Pods(r.cfg.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	live := make(map[string]bool)
	for _, pod := range pods.Items {
		if pod.UID == "" {
			return nil, errors.New("incomplete Carrier inventory")
		}
		// Include terminating, unready and relabelled Pods.
		live[protocol.PodUIDHash(string(pod.UID))] = true
	}
	sandboxes, err := s.cfg.Meta.ListSandboxes(ctx)
	if err != nil {
		return nil, err
	}
	templates, err := s.cfg.Meta.ListTemplates(ctx)
	if err != nil {
		return nil, err
	}
	keep := func(slot, id string, execution int64, lifecycle string) {
		if slot != "" {
			req := protocol.ReleaseSlotRequest{SlotID: slot, SandboxID: id, ExecutionID: execution, LifecycleID: lifecycle}
			live[req.ReleaseKey()] = true
		}
	}
	for _, sb := range sandboxes {
		keep(sb.CurrentSlotID, sb.SandboxID, sb.ExecutionID, sb.LifecycleID)
		if p := sb.PendingPlacement; p != nil {
			keep(p.Slot.SlotID, sb.SandboxID, sb.ExecutionID, sb.LifecycleID)
		}
	}
	for _, t := range templates {
		if b := t.Build; b != nil {
			keep(b.Slot.SlotID, "builder-"+t.TemplateID, 1, b.LifecycleID)
		}
	}
	return live, nil
}

// Unlike chunk reachability, a retired snapshot name cannot be reused.
// Review all workers together without holding the global publication lock.
// On an incomplete inventory withhold approval for that entire class.
func (s *Server) reviewRetention(ctx context.Context, nodes []protocol.NodeHeartbeat) {
	var targets []protocol.NodeHeartbeat
	var ids []string
	needReleases := false
	for _, node := range nodes {
		r := node.RetentionReview
		if !r.Valid() || len(r.Snapshots)+len(r.Releases) == 0 {
			continue
		}
		targets = append(targets, node)
		ids = append(ids, r.Snapshots...)
		needReleases = needReleases || len(r.Releases) > 0
	}
	if len(targets) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	retired := make(map[string]bool)
	if len(ids) > 0 {
		if approved, err := s.cfg.Meta.RetiredSnapshots(ctx, ids); err == nil {
			for _, id := range approved {
				retired[id] = true
			}
		}
	}
	var live map[string]bool
	if needReleases {
		if refs, err := s.releaseReferences(ctx); err == nil {
			live = refs
		}
	}
	s.deliverReviews(ctx, targets, func(ctx context.Context, node protocol.NodeHeartbeat, worker *protocol.NodeControlClient) {
		r := node.RetentionReview
		reply := protocol.RetentionReview{ID: r.ID}
		for _, id := range r.Snapshots {
			if retired[id] {
				reply.Snapshots = append(reply.Snapshots, id)
			}
		}
		for _, record := range r.Releases {
			if live != nil && !live[record.PodHash] && !live[record.ReceiptKey] {
				reply.Releases = append(reply.Releases, record)
			}
		}
		_, _ = worker.ReviewRetention(ctx, &reply)
	})
}
