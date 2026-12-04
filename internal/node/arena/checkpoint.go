package arena

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/kontinue-sh/kontinue/internal/durablefs"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"
)

type checkpointBlob struct {
	key    string
	hash   string
	size   int64
	reused bool
}

func checkpointArtifacts(mf *protocol.SnapshotManifest) []checkpointBlob {
	var artifacts []checkpointBlob
	for _, art := range []checkpointBlob{
		{key: protocol.GVisorCheckpointImg, hash: mf.CheckpointImgHash, size: mf.CheckpointImgSize},
		{key: protocol.GVisorPagesMetaImg, hash: mf.PagesMetaImgHash, size: mf.PagesMetaImgSize},
		{key: protocol.RootfsUpperTar, hash: mf.RootfsUpperTarHash, size: mf.RootfsUpperTarSize},
	} {
		if art.hash != "" || art.size != 0 {
			art.key = storage.ArtifactKey(mf.SnapshotID, art.key)
			artifacts = append(artifacts, art)
		}
	}
	return artifacts
}

func (m *Manager) CheckpointManifestExists(ctx context.Context, snapshotID string) (bool, error) {
	if !protocol.ValidSnapshotID(snapshotID) {
		return false, fmt.Errorf("invalid snapshot ID")
	}
	key := storage.ArtifactKey(snapshotID, protocol.ManifestFileName)
	if _, err := os.Lstat(filepath.Join(m.cfg.L2CASDir, key)); !errors.Is(err, os.ErrNotExist) {
		return err == nil, err
	}
	if m.cfg.RemoteStore != nil {
		return m.cfg.RemoteStore.HasBlob(ctx, key)
	}
	return false, nil
}

func (m *Manager) checkpointManifestURI(snapshotID string) string {
	if m.cfg.RemoteStore != nil {
		return m.cfg.RemoteStore.ManifestURI(snapshotID)
	}
	return "local://" + filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(snapshotID, protocol.ManifestFileName))
}

func (m *Manager) writeCheckpointManifest(mf *protocol.SnapshotManifest) error {
	raw, err := json.Marshal(mf)
	if err != nil {
		return err
	}
	path := filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(mf.SnapshotID, protocol.ManifestFileName))
	if err := writeAtomicFile(path, raw); err != nil {
		return err
	}
	if err := durablefs.SyncParents(m.cfg.L2CASDir, filepath.Dir(path)); err != nil {
		return err
	}
	return nil
}

func (m *Manager) publishCheckpointManifest(ctx context.Context, mf *protocol.SnapshotManifest) error {
	if err := m.writeCheckpointManifest(mf); err != nil {
		return err
	}
	if m.cfg.RemoteStore != nil {
		_, err := m.uploadSnapshotToRemote(ctx, mf)
		return err
	}
	return nil
}

// RecoverCheckpoint verifies the manifest against the owner's staged result.
// The remote manifest is the last write, after all referenced blobs are uploaded.
func (m *Manager) RecoverCheckpoint(ctx context.Context, mf *protocol.SnapshotManifest, uri string) error {
	if err := mf.ValidateCheckpoint(); err != nil {
		return err
	}
	if uri != m.checkpointManifestURI(mf.SnapshotID) {
		return fmt.Errorf("storage location for checkpoint %s changed since staging", mf.SnapshotID)
	}
	local, err := m.LoadLocalManifest(mf.SnapshotID)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if local != nil && !sameCheckpointManifest(local, mf) {
		return fmt.Errorf("local manifest for %s differs from the staged checkpoint", mf.SnapshotID)
	}
	if m.cfg.RemoteStore != nil {
		remote, err := m.cfg.RemoteStore.GetManifest(ctx, mf.SnapshotID)
		if err == nil {
			if !sameCheckpointManifest(remote, mf) {
				return fmt.Errorf("remote manifest for %s differs from the staged checkpoint", mf.SnapshotID)
			}
			if err := forEachCheckpointBlob(ctx, mf, m.ensureRemoteCheckpointBlob); err != nil {
				return err
			}
			if err := m.cfg.RemoteStore.ConfirmBlob(ctx, storage.ArtifactKey(mf.SnapshotID, protocol.ManifestFileName)); err != nil {
				return err
			}
			return m.writeCheckpointManifest(mf)
		}
		if !errors.Is(err, storage.ErrObjectNotFound) {
			return err
		}
	}
	if m.cfg.RemoteStore == nil {
		if err := m.confirmStagedCheckpoint(ctx, mf); err != nil {
			return err
		}
	}

	return m.publishCheckpointManifest(ctx, mf)
}

func sameCheckpointManifest(a, b *protocol.SnapshotManifest) bool {
	if a == nil || b == nil {
		return false
	}
	left, err := a.CheckpointDigest()
	return err == nil && b.VerifyCheckpointDigest(left) == nil
}

func forEachCheckpointBlob(ctx context.Context, mf *protocol.SnapshotManifest, visit func(context.Context, checkpointBlob) error) error {
	blobs := checkpointArtifacts(mf)
	for _, chunk := range mf.Chunks {
		if !chunk.ZeroChunk {
			blobs = append(blobs, checkpointBlob{key: storage.ChunkKey(chunk.Blake3Hash), hash: chunk.Blake3Hash, size: int64(chunk.Length), reused: chunk.ReusedFromParent})
		}
	}
	checks, ctx := errgroup.WithContext(ctx)
	checks.SetLimit(16)
	seen := make(map[string]bool, len(blobs))
	for _, blob := range blobs {
		if seen[blob.key] {
			continue
		}
		seen[blob.key] = true
		checks.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return visit(ctx, blob)
		})
	}
	return checks.Wait()
}

func (m *Manager) confirmStagedCheckpoint(ctx context.Context, mf *protocol.SnapshotManifest) error {
	return forEachCheckpointBlob(ctx, mf, func(ctx context.Context, blob checkpointBlob) error {
		path := filepath.Join(m.cfg.L2CASDir, blob.key)
		if err := verifyLocalCheckpointBlob(path, blob); err != nil {
			return err
		}
		if err := durablefs.Sync(path); err != nil {
			return err
		}
		return durablefs.SyncParents(m.cfg.L2CASDir, filepath.Dir(path))
	})
}

// A content-addressed key can survive a truncated write or a storage fault.
// Repair only from an independently verified local copy of the same bytes.
func (m *Manager) ensureRemoteCheckpointBlob(ctx context.Context, blob checkpointBlob) error {
	source, err := storage.OpenBlob(ctx, m.cfg.RemoteStore, blob.key)
	if err == nil {
		stop := context.AfterFunc(ctx, func() { _ = source.Close() })
		err = storage.CopyVerifiedBlob(io.Discard, source, blob.key, blob.hash, blob.size)
		stop()
		_ = source.Close()
	}
	if errors.Is(err, storage.ErrObjectNotFound) || errors.Is(err, storage.ErrBlobIntegrity) {
		if repairErr := m.uploadCheckpointBlob(ctx, blob); repairErr != nil {
			return errors.Join(err, repairErr)
		}
		return nil
	}
	if err != nil {
		return err
	}
	// A prior filesystem upload may have renamed the object and then
	// failed to persist its directory. A matching read alone cannot finish it.
	return m.cfg.RemoteStore.ConfirmBlob(ctx, blob.key)
}

func (m *Manager) uploadCheckpointBlob(ctx context.Context, blob checkpointBlob) error {
	local, err := openCheckpointBlob(filepath.Join(m.cfg.L2CASDir, blob.key), blob)
	if err != nil {
		return err
	}
	defer local.Close()
	if err := storage.CopyVerifiedBlob(io.Discard, local, blob.key, blob.hash, blob.size); err != nil {
		return err
	}
	// CAS writers replace files atomically. This descriptor still points at
	// the verified contents if another snapshot replaces the same key.
	if blob.size == 0 {
		return m.cfg.RemoteStore.PutBlob(ctx, blob.key, bytes.NewReader(nil), 0)
	}
	return m.cfg.RemoteStore.PutBlob(ctx, blob.key, io.NewSectionReader(local, 0, blob.size), blob.size)
}

// An abandoned pipe at a regular-file key must not block a capture or replay.
func openCheckpointBlob(path string, blob checkpointBlob) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil && (!info.Mode().IsRegular() || info.Size() != blob.size) {
		err = fmt.Errorf("%s: %w", blob.key, storage.ErrBlobIntegrity)
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func verifyLocalCheckpointBlob(path string, blob checkpointBlob) error {
	f, err := openCheckpointBlob(path, blob)
	if err != nil {
		return err
	}
	defer f.Close()
	return storage.CopyVerifiedBlob(io.Discard, f, blob.key, blob.hash, blob.size)
}
