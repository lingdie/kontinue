package arena

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

func (m *Manager) LoadLocalManifest(snapshotID string) (*protocol.SnapshotManifest, error) {
	if !protocol.ValidSnapshotID(snapshotID) {
		return nil, fmt.Errorf("invalid snapshot ID")
	}
	if m.cfg.L2CASDir == "" {
		return nil, os.ErrNotExist
	}
	p := filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(snapshotID, protocol.ManifestFileName))
	raw, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	var mf protocol.SnapshotManifest
	if err := json.Unmarshal(raw, &mf); err != nil {
		return nil, err
	}
	if err := validateManifestSnapshot(&mf, snapshotID); err != nil {
		return nil, err
	}
	return &mf, nil
}

func (m *Manager) ReadLocalChunk(blake3Hash string) ([]byte, error) {
	if !protocol.ValidChunkHash(blake3Hash) {
		return nil, fmt.Errorf("invalid chunk digest")
	}
	if m.cfg.L2CASDir == "" {
		return nil, os.ErrNotExist
	}
	var readErr error
	for i, path := range localChunkPaths(m.cfg.L2CASDir, blake3Hash) {
		data, err := readPeerPage(path, blake3Hash)
		if err == nil {
			if i == 1 {
				touchCachedPage(path)
			}
			return data, nil
		}
		readErr = errors.Join(readErr, err)
	}
	return nil, readErr
}

func (m *Manager) ResolveManifest(ctx context.Context, snapshotID string) (*protocol.SnapshotManifest, error) {
	return m.resolveManifest(ctx, snapshotID, "")
}

// ResolvePublishedManifest authenticates a cached or remote manifest against the capture receipt.
func (m *Manager) ResolvePublishedManifest(ctx context.Context, snapshotID, digest string) (*protocol.SnapshotManifest, error) {
	if !protocol.ValidChunkHash(digest) {
		return nil, fmt.Errorf("missing or invalid publication digest for %s", snapshotID)
	}
	return m.resolveManifest(ctx, snapshotID, digest)
}

func (m *Manager) resolveManifest(ctx context.Context, snapshotID, digest string) (*protocol.SnapshotManifest, error) {
	if !protocol.ValidSnapshotID(snapshotID) {
		return nil, fmt.Errorf("invalid snapshot ID")
	}
	local, localErr := m.LoadLocalManifest(snapshotID)
	if localErr == nil && digest != "" {
		localErr = local.VerifyCheckpointDigest(digest)
	}
	if localErr == nil {
		return local, nil
	}
	if m.cfg.RemoteStore != nil {
		mf, err := m.cfg.RemoteStore.GetManifest(ctx, snapshotID)
		if err != nil {
			return nil, err
		}
		if err := validateManifestSnapshot(mf, snapshotID); err != nil {
			return nil, err
		}
		if digest != "" {
			if err := mf.VerifyCheckpointDigest(digest); err != nil {
				return nil, err
			}
		}
		if m.cfg.L2CASDir != "" {
			if raw, err := json.Marshal(mf); err == nil {
				defer m.captureGC.protect()()
				_ = writeAtomicFile(filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(snapshotID, protocol.ManifestFileName)), raw)
			}
		}
		return mf, nil
	}
	return nil, localErr
}

func validateManifestSnapshot(mf *protocol.SnapshotManifest, snapshotID string) error {
	if mf == nil || mf.SnapshotID != snapshotID {
		return fmt.Errorf("manifest snapshot ID mismatch: requested %q", snapshotID)
	}
	return mf.ValidatePageMap()
}
