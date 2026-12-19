package arena

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/kontinue-sh/kontinue/internal/durablefs"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

// StageFilesystemLayer verifies the complete layer in private storage before
// the runtime applies its changes to a guest filesystem.
func (m *Manager) StageFilesystemLayer(ctx context.Context, mf *protocol.SnapshotManifest, targetDir string) (path string, err error) {
	defer m.captureGC.protect()()
	if mf == nil || !protocol.ValidSnapshotID(mf.SnapshotID) {
		return "", errors.New("invalid filesystem manifest")
	}
	if !mf.HasFilesystemLayer() {
		return "", fmt.Errorf("snapshot %s does not contain a filesystem layer", mf.SnapshotID)
	}
	if err := writeWithPageReclaim(ctx, m.cfg.L2CASDir, targetDir, 0, func() error {
		return os.Mkdir(targetDir, 0700)
	}); err != nil {
		return "", err
	}
	defer func() {
		if err != nil {
			_ = os.RemoveAll(targetDir)
		}
	}()
	path = filepath.Join(targetDir, protocol.RootfsUpperTar)
	blob := checkpointBlob{
		key:  storage.ArtifactKey(mf.SnapshotID, protocol.RootfsUpperTar),
		hash: mf.RootfsUpperTarHash,
		size: mf.RootfsUpperTarSize,
	}
	if err := m.stageRestoreArtifact(ctx, blob, path, false); err != nil {
		return "", err
	}
	return path, nil
}

func coreBlobs(mf *protocol.SnapshotManifest) [2]checkpointBlob {
	return [2]checkpointBlob{
		{
			key:  storage.ArtifactKey(mf.SnapshotID, protocol.GVisorCheckpointImg),
			hash: mf.CheckpointImgHash,
			size: mf.CheckpointImgSize,
		},
		{
			key:  storage.ArtifactKey(mf.SnapshotID, protocol.GVisorPagesMetaImg),
			hash: mf.PagesMetaImgHash,
			size: mf.PagesMetaImgSize,
		},
	}
}

// Materialized views and L1 pins own their copies of the runtime state files.
func (m *Manager) materializeCoreArtifacts(ctx context.Context, dir string, mf *protocol.SnapshotManifest) (int64, error) {
	var copied int64
	for _, blob := range coreBlobs(mf) {
		if !mf.IncludeMemory && blob.hash == "" && blob.size == 0 {
			continue
		}
		if err := m.stageRestoreArtifact(ctx, blob, filepath.Join(dir, filepath.Base(blob.key)), true); err != nil {
			return 0, err
		}
		copied += blob.size
	}
	return copied, nil
}

func copyRestoreBlob(ctx context.Context, dst io.Writer, src io.ReadCloser, blob checkpointBlob) error {
	defer src.Close()
	stop := context.AfterFunc(ctx, func() { _ = src.Close() })
	defer stop()
	return errors.Join(storage.CopyVerifiedBlob(dst, src, blob.key, blob.hash, blob.size), ctx.Err())
}

func (m *Manager) downloadRestoreBlob(ctx context.Context, out *os.File, blob checkpointBlob) error {
	remote, err := storage.OpenBlob(ctx, m.cfg.RemoteStore, blob.key)
	if err != nil {
		return err
	}
	return copyRestoreBlob(ctx, out, remote, blob)
}

// Active materialized views may be writable. Keep a separate cache inode.
func cacheRestoreBlob(ctx context.Context, localPath, source string, blob checkpointBlob) {
	if err := writeAtomic(localPath, func(dst *os.File) error {
		src, err := os.Open(source)
		if err != nil {
			return err
		}
		return copyRestoreBlob(ctx, dst, src, blob)
	}); err == nil {
		_ = durablefs.Sync(filepath.Dir(localPath))
	}
}

func (m *Manager) stageRestoreArtifact(ctx context.Context, blob checkpointBlob, path string, cacheMissing bool) error {
	if !protocol.ValidChunkHash(blob.hash) || blob.size < 0 {
		return fmt.Errorf("invalid restore metadata for %s", blob.key)
	}
	localPath := filepath.Join(m.cfg.L2CASDir, blob.key)
	return writeWithPageReclaim(ctx, m.cfg.L2CASDir, path, uint64(blob.size), func() error {
		out, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
		if err != nil {
			return err
		}
		localErr := os.ErrNotExist
		if m.cfg.L2CASDir != "" {
			var local *os.File
			local, localErr = openCheckpointBlob(localPath, blob)
			if localErr == nil {
				localErr = copyRestoreBlob(ctx, out, local, blob)
			}
		}
		if localErr == nil {
			return out.Close()
		}
		if m.cfg.RemoteStore == nil || ctx.Err() != nil || errors.Is(localErr, syscall.ENOSPC) {
			return errors.Join(localErr, out.Close(), ctx.Err())
		}
		// A local read may have written a correct prefix before failing.
		if _, err := out.Seek(0, io.SeekStart); err != nil {
			return errors.Join(err, out.Close())
		}
		if err := out.Truncate(0); err != nil {
			return errors.Join(err, out.Close())
		}
		err = m.downloadRestoreBlob(ctx, out, blob)
		if err = errors.Join(err, out.Close()); err != nil {
			return errors.Join(localErr, err)
		}
		if m.cfg.L2CASDir != "" && (cacheMissing || errors.Is(localErr, storage.ErrBlobIntegrity)) {
			cacheRestoreBlob(ctx, localPath, path, blob)
		}
		return nil
	})
}

type openedCore struct {
	blob checkpointBlob
	file *os.File
}

type mountedCore [2]openedCore

func (files *mountedCore) close() {
	for i := range files {
		if files[i].file != nil {
			_ = files[i].file.Close()
			files[i].file = nil
		}
	}
}

func (m *Manager) openMountedCore(ctx context.Context, mf *protocol.SnapshotManifest, staging string) (*mountedCore, error) {
	var files mountedCore
	for i, blob := range coreBlobs(mf) {
		files[i].blob = blob
		if !mf.IncludeMemory && blob.hash == "" && blob.size == 0 {
			continue
		}
		f, err := m.openRestoreBlob(ctx, blob, staging)
		if err != nil {
			files.close()
			return nil, err
		}
		files[i].file = f
	}
	return &files, nil
}

// Keep the verified inode open through unmount. Concurrent cache publication
// can rename over its path while the kernel services reads from this view.
func (m *Manager) openRestoreBlob(ctx context.Context, blob checkpointBlob, staging string) (*os.File, error) {
	if !protocol.ValidChunkHash(blob.hash) || blob.size < 0 {
		return nil, fmt.Errorf("invalid restore metadata for %s", blob.key)
	}
	local := filepath.Join(m.cfg.L2CASDir, blob.key)
	f, localErr := openCheckpointBlob(local, blob)
	if localErr == nil {
		localErr = storage.CopyVerifiedBlob(io.Discard, f, blob.key, blob.hash, blob.size)
		if localErr == nil && ctx.Err() == nil {
			return f, nil
		}
		_ = f.Close()
	}
	if m.cfg.RemoteStore == nil || ctx.Err() != nil {
		return nil, errors.Join(localErr, ctx.Err())
	}

	// Staging and the snapshot cache normally share a filesystem. Publish the
	// checked download with a rename, leaving this view's descriptor intact.
	err := writeWithPageReclaim(ctx, m.cfg.L2CASDir, staging, uint64(blob.size), func() error {
		var err error
		f, err = os.CreateTemp(staging, ".core-*")
		if err != nil {
			return err
		}
		defer os.Remove(f.Name())
		if err := m.downloadRestoreBlob(ctx, f, blob); err != nil {
			_ = f.Close()
			return err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return err
		}
		dir := filepath.Dir(local)
		if err := os.MkdirAll(dir, 0700); err == nil {
			switch err := os.Rename(f.Name(), local); {
			case err == nil:
				_ = durablefs.Sync(dir)
			case errors.Is(err, syscall.EXDEV):
				cacheRestoreBlob(ctx, local, f.Name(), blob)
			}
		}
		return nil
	})
	if err != nil {
		return nil, errors.Join(localErr, err)
	}
	return f, nil
}
