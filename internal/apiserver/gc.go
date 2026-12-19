package apiserver

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

func (s *Server) collectSnapshots(ctx context.Context) error {
	if s.cfg.CAS == nil {
		return nil
	}
	// Workers ask only for locally verified chunks whose remote GET returned
	// not found. Reuse the same authoritative mark as remote collection.
	var reviews []protocol.NodeHeartbeat
	if s.cfg.Catalog != nil {
		nodes, err := s.cfg.Catalog.ListHealthyNodes(ctx)
		if err == nil {
			s.reviewRetention(ctx, nodes)
			for _, node := range nodes {
				if node.ArenaPressure && node.CaptureReview.Valid() && len(node.CaptureReview.Hashes) > 0 {
					reviews = append(reviews, node)
				}
			}
		}
	}
	if len(reviews) == 0 {
		candidates, err := s.cfg.Meta.ListGCandidateSnapshots(ctx)
		if err != nil || len(candidates) == 0 {
			return err
		}
	}
	live := map[string]bool{}
	if err := s.markAndCollect(ctx, live, len(reviews) > 0); err != nil {
		return err
	}
	// No snapshot lock during node RPCs. A new capture on the origin
	// invalidates its proposal before it can reuse a content-addressed inode.
	if len(reviews) > 0 {
		s.deliverCaptureReviews(ctx, reviews, live)
	}
	return nil
}

func (s *Server) markAndCollect(ctx context.Context, live map[string]bool, review bool) error {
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
	candidates, err := s.cfg.Meta.ListGCandidateSnapshots(ctx)
	if err != nil || (len(candidates) == 0 && !review) {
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
	if local, ok := s.cfg.CAS.(*storage.LocalFSBackend); ok && len(candidates) > 0 {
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

// A delivery failure leaves the worker's files intact. Heartbeats repeat the
// proposal until accepted, invalidated or expired. Bound the whole fan-out.
func (s *Server) deliverCaptureReviews(ctx context.Context, nodes []protocol.NodeHeartbeat, live map[string]bool) {
	s.deliverReviews(ctx, nodes, func(ctx context.Context, node protocol.NodeHeartbeat, worker *protocol.NodeControlClient) {
		reply := protocol.CaptureReview{ID: node.CaptureReview.ID}
		for _, hash := range node.CaptureReview.Hashes {
			if !live[hash] {
				reply.Hashes = append(reply.Hashes, hash)
			}
		}
		_, _ = worker.ReviewCapturedChunks(ctx, &reply)
	})
}

func (s *Server) deliverReviews(ctx context.Context, nodes []protocol.NodeHeartbeat, send func(context.Context, protocol.NodeHeartbeat, *protocol.NodeControlClient)) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	defer wg.Wait()
	slots := make(chan struct{}, 8)
	for _, node := range nodes {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		wg.Go(func() {
			defer func() { <-slots }()
			worker, err := s.nodeClient(ctx, node.NodeID, node.GRPCAddr)
			if err == nil {
				send(ctx, node, worker)
			}
		})
	}
}
