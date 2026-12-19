package arena

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/kontinue-sh/kontinue/internal/durablefs"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"lukechampine.com/blake3"
)

func (m *Manager) PrewarmToL1Tmpfs(ctx context.Context, mf *protocol.SnapshotManifest) (path string, err error) {
	defer m.captureGC.protect()()
	if mf == nil || !protocol.ValidSnapshotID(mf.SnapshotID) {
		return "", errors.New("invalid prewarm manifest")
	}
	ctx, span := telemetry.StartSpan(ctx, "kontinue-arena", "arena.prewarm_l1_tmpfs",
		attribute.String(telemetry.AttrSnapshotID, mf.SnapshotID),
	)
	defer func() { telemetry.EndSpan(span, err) }()

	if m.cfg.L1TmpfsDir == "" {
		return "", errors.New("L1 pin directory is not configured")
	}
	if err := mf.ValidatePageMap(); err != nil {
		return "", err
	}
	key, err := pinPath(m.cfg.L1TmpfsDir, mf)
	if err != nil {
		return "", err
	}
	build, err := durablefs.LockDirectory(ctx, m.cfg.L1TmpfsDir)
	if err != nil {
		return "", err
	}
	defer build.Close()
	tmp := filepath.Join(m.cfg.L1TmpfsDir, ".pin-building")
	// A stopped builder may have left this private directory on the host tmpfs.
	if err := os.RemoveAll(tmp); err != nil {
		return "", err
	}
	if _, err := os.Lstat(key); err == nil {
		pin, verifyErr := m.verifyPin(ctx, key, key, mf)
		if verifyErr == nil {
			m.notePin(mf.SnapshotID, pin)
			return key, nil
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		m.pinMu.Lock()
		err = m.removePin(key)
		m.pinMu.Unlock()
		if err != nil {
			return "", err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err := m.makePinSpace(ctx, mf); err != nil {
		return "", err
	}
	if err := os.Mkdir(tmp, 0700); err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)
	_, err = m.materializeCoreArtifacts(ctx, tmp, mf)
	if err != nil {
		return "", err
	}
	reader, err := NewLazyPageReader(ctx, LazyReaderOptions{
		Manifest:       mf,
		LocalCASDir:    m.cfg.L2CASDir,
		BackingFile:    filepath.Join(tmp, "backing"),
		RemoteStore:    m.cfg.RemoteStore,
		NodeRPC:        m.cfg.NodeRPC,
		OriginPeerAddr: m.originPeer(ctx, mf),
	})
	if err != nil {
		return "", err
	}
	err = materializePages(ctx, tmp, reader)
	if err = errors.Join(err, reader.Close()); err != nil {
		return "", err
	}
	pin, err := m.verifyPin(ctx, tmp, key, mf)
	if err != nil {
		return "", err
	}
	if err := os.Rename(tmp, key); err != nil {
		return "", err
	}
	m.notePin(mf.SnapshotID, pin)
	return key, nil
}

func verifyPinnedCore(dir string, mf *protocol.SnapshotManifest) error {
	for _, blob := range []checkpointBlob{
		{key: protocol.GVisorCheckpointImg, hash: mf.CheckpointImgHash, size: mf.CheckpointImgSize},
		{key: protocol.GVisorPagesMetaImg, hash: mf.PagesMetaImgHash, size: mf.PagesMetaImgSize},
	} {
		if blob.size == 0 && !mf.IncludeMemory && blob.hash == "" {
			continue
		}
		err := verifyLocalCheckpointBlob(filepath.Join(dir, blob.key), blob)
		if errors.Is(err, os.ErrNotExist) && blob.size == 0 && blob.hash == fmt.Sprintf("%x", blake3.Sum256(nil)) {
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// A restored cluster may reuse an address once recorded in a manifest. Only
// dial the currently registered origin, and go straight to CAS if it is gone.
func (m *Manager) originPeer(ctx context.Context, mf *protocol.SnapshotManifest) string {
	if mf.OriginNodeID == m.cfg.NodeID {
		return ""
	}
	if m.cfg.LookupPeer == nil {
		return mf.OriginPeerAddr
	}
	if mf.OriginNodeID == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, peerTimeout)
	defer cancel()
	hb, err := m.cfg.LookupPeer(ctx, mf.OriginNodeID)
	if err != nil || hb == nil || hb.NodeID != mf.OriginNodeID {
		return ""
	}
	return hb.P2PAddr
}

func pinPath(root string, mf *protocol.SnapshotManifest) (string, error) {
	// A prewarm from an incorrect page map must not satisfy a later catalog-verified restore.
	digest, err := mf.CheckpointDigest()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, digest), nil
}
