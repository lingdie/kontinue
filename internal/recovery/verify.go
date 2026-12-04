// Package recovery verifies durable snapshot data independently of worker caches.
package recovery

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"golang.org/x/sync/errgroup"
)

type Verification struct {
	Snapshots int
	Objects   int
	Bytes     int64
}

// VerifySnapshots holds a shared publication lock so GC cannot unlink objects
// while checking the metadata inventory. New snapshots can still be published.
func VerifySnapshots(ctx context.Context, meta store.MetadataStore, cas storage.Backend, workers int) (Verification, error) {
	var result Verification
	if workers < 1 {
		return result, fmt.Errorf("verification concurrency must be positive")
	}
	release, err := meta.LockSnapshotSet(ctx, false)
	if err != nil {
		return result, err
	}
	defer release()
	snaps, err := meta.ListAllSnapshots(ctx)
	if err != nil {
		return result, err
	}
	seen := make(map[[32]byte]int32)
	for _, snap := range snaps {
		if !protocol.ValidSnapshotID(snap.SnapshotID) {
			return result, fmt.Errorf("invalid snapshot ID in metadata")
		}
		mf, err := cas.GetManifest(ctx, snap.SnapshotID)
		if err != nil {
			return result, fmt.Errorf("read manifest %s: %w", snap.SnapshotID, err)
		}
		if mf == nil || mf.SchemaVersion != 1 || mf.SnapshotID != snap.SnapshotID ||
			mf.Kind != snap.Kind || mf.BaseImage != snap.BaseImage || mf.TemplateID != snap.TemplateID ||
			mf.ParentSnapshotID != snap.ParentSnapshotID || mf.BootstrapToken != snap.BootstrapToken ||
			mf.PagesImgTotalSize != snap.TotalMemoryBytes || mf.DirtyMemoryBytes != snap.DirtyMemoryBytes ||
			mf.DirtyChunkCount != snap.DirtyChunks || mf.ReusedChunkCount != snap.ReusedChunks {
			return result, fmt.Errorf("snapshot %s manifest and metadata disagree", snap.SnapshotID)
		}
		// Restore placement reads PostgreSQL while the worker reads the CAS
		// manifest. Verify the identity each will use before reading page data.
		if mf.IncludeMemory && !mf.Fingerprint.CompatibleWith(snap.Fingerprint) {
			return result, fmt.Errorf("snapshot %s has missing or conflicting memory restore fingerprints", snap.SnapshotID)
		}
		if !mf.IncludeMemory && !mf.Fingerprint.SameArchitecture(snap.Fingerprint) {
			return result, fmt.Errorf("snapshot %s has missing or conflicting filesystem architectures", snap.SnapshotID)
		}
		if err := verifyManifest(ctx, cas, mf, workers, seen, &result); err != nil {
			return result, fmt.Errorf("verify snapshot %s: %w", snap.SnapshotID, err)
		}
		result.Snapshots++
	}
	return result, ctx.Err()
}

func verifyManifest(ctx context.Context, cas storage.Backend, mf *protocol.SnapshotManifest, workers int, seen map[[32]byte]int32, result *Verification) error {
	// Each upload publishes page objects and core artifacts before its manifest.
	// Validate the entire page map before using its strings as storage keys.
	if err := mf.ValidatePageMap(); err != nil {
		return err
	}
	if !mf.IncludeMemory && !mf.HasFilesystemLayer() {
		return fmt.Errorf("invalid filesystem-only checkpoint")
	}
	if mf.IncludeMemory && (mf.CheckpointImgHash == "" || mf.PagesMetaImgHash == "") {
		return fmt.Errorf("missing memory checkpoint metadata")
	}
	group, workCtx := errgroup.WithContext(ctx)
	group.SetLimit(workers)
	var count int
	var total int64
	check := func(key, hash string, size int64) {
		count++
		total += size
		group.Go(func() error {
			if err := workCtx.Err(); err != nil {
				return err
			}
			source, err := storage.OpenBlob(workCtx, cas, key)
			if err != nil {
				return fmt.Errorf("open %s: %w", key, err)
			}
			defer source.Close()
			stop := context.AfterFunc(workCtx, func() { _ = source.Close() })
			defer stop()
			return storage.CopyVerifiedBlob(io.Discard, source, key, hash, size)
		})
	}
	for _, a := range []struct {
		name, hash string
		size       int64
	}{
		{protocol.GVisorCheckpointImg, mf.CheckpointImgHash, mf.CheckpointImgSize},
		{protocol.GVisorPagesMetaImg, mf.PagesMetaImgHash, mf.PagesMetaImgSize},
		{protocol.RootfsUpperTar, mf.RootfsUpperTarHash, mf.RootfsUpperTarSize},
	} {
		if a.hash != "" || a.size != 0 {
			check(storage.ArtifactKey(mf.SnapshotID, a.name), a.hash, a.size)
		}
	}
	var mapErr error
	for i, ch := range mf.Chunks {
		if workCtx.Err() != nil {
			break
		}
		if ch.ZeroChunk {
			continue
		}
		var digest [32]byte
		// ValidatePageMap checked every digest before the first object read.
		_, _ = hex.Decode(digest[:], []byte(ch.Blake3Hash))
		if size, ok := seen[digest]; ok {
			if size != ch.Length {
				mapErr = fmt.Errorf("conflicting length for chunk %d", i)
				break
			}
			continue
		}
		seen[digest] = ch.Length
		check(storage.ChunkKey(ch.Blake3Hash), ch.Blake3Hash, int64(ch.Length))
	}
	if err := group.Wait(); err != nil {
		return err
	}
	if mapErr != nil {
		return mapErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	result.Objects += count
	result.Bytes += total
	return nil
}
