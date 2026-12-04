package arena

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/kontinue-sh/kontinue/internal/durablefs"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"golang.org/x/sys/unix"
)

// Capture writers and their publication journal exclusively own cas/chunks.
// Only the second path contains replaceable copies obtained from another node
// or the object store. Both can satisfy a restore or a request from a peer.
func localChunkPaths(root, hash string) [2]string {
	return [2]string{
		filepath.Join(root, storage.ChunkKey(hash)),
		cachedPagePath(root, hash),
	}
}

func cachedPagePath(root, hash string) string {
	return filepath.Join(root, "page-cache", hash[:2], hash+".bin")
}

// The peer knows the hash but has no manifest length. Check the open inode
// before allocating a response and detect content changes during the read.
func readPeerPage(path, hash string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() <= 0 || st.Size() > protocol.DefaultChunkSize {
		return nil, storage.ErrBlobIntegrity
	}
	return readVerifiedChunk(f, protocol.ChunkRef{Blake3Hash: hash, Length: int32(st.Size())})
}

func touchCachedPage(path string) {
	now := time.Now()
	_ = os.Chtimes(path, now, now)
}

// A captured object may already back a staged journal entry. A repair must
// use the same atomic publication and directory sync as a verified capture.
func repairCapturedPage(path string, data []byte) {
	if path != "" && writeAtomicFile(path, data) == nil {
		_ = durablefs.Sync(filepath.Dir(path))
	}
}

// Start collection before pages consume the last tenth of bytes or inodes.
// Restore a fifth of free space on that mount to amortize directory scans.
func pageCacheHasRoom(dir string, requested uint64, divisor uint64) (bool, error) {
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil {
		return false, err
	}
	block := uint64(fs.Bsize)
	if block == 0 {
		return false, errors.New("page cache filesystem reports zero block size")
	}
	blocks := requested / block
	if requested%block != 0 {
		blocks++
	}
	available := uint64(fs.Bavail)
	// Two inodes allow for a new shard and an atomic replacement.
	return available >= blocks && available-blocks >= uint64(fs.Blocks)/divisor &&
		(fs.Files == 0 || uint64(fs.Ffree) >= 2+uint64(fs.Files)/divisor), nil
}

// Readers keep an open inode if eviction unlinks its cache entry. Writers
// hold a shared directory lock while publishing so exclusive collection can
// also remove partial downloads left by a stopped process.
func cacheDownloadedPage(ctx context.Context, root, hash string, data []byte) {
	dir := filepath.Join(root, "page-cache")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return
	}
	requested := uint64(len(data))
	if ok, _ := reclaimPageCache(ctx, dir, requested); !ok {
		return
	}
	lock, err := os.Open(dir)
	if err != nil {
		return
	}
	defer lock.Close()
	if unix.Flock(int(lock.Fd()), unix.LOCK_SH|unix.LOCK_NB) != nil || ctx.Err() != nil {
		return
	}
	if ok, _ := pageCacheHasRoom(dir, requested, 10); ok {
		_ = writeAtomicFile(cachedPagePath(root, hash), data)
	}
}

func reclaimPageCache(ctx context.Context, dir string, requested uint64) (bool, error) {
	if ok, err := pageCacheHasRoom(dir, requested, 10); ok || err != nil {
		return ok, err
	}
	lock, err := lockDirectory(ctx, dir)
	if err != nil {
		return false, err
	}
	defer lock.Close()
	if ok, err := pageCacheHasRoom(dir, requested, 10); ok || err != nil {
		return ok, err
	}
	shards, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	now := time.Now()
	// Stream directory entries in bounded batches. Cold pages go first.
	// The last pass also admits entries whose timestamp is ahead of this node.
	for _, cutoff := range []time.Time{now.Add(-24 * time.Hour), now.Add(-time.Hour), {}} {
		for _, shard := range shards {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			name := shard.Name()
			if !shard.IsDir() || len(name) != 2 || strings.Trim(name, "0123456789abcdef") != "" {
				continue
			}
			ready, err := trimPageCacheShard(ctx, dir, name, cutoff, requested)
			if ready || err != nil {
				return ready, err
			}
		}
	}
	return pageCacheHasRoom(dir, requested, 10)
}

func trimPageCacheShard(ctx context.Context, root, shard string, cutoff time.Time, requested uint64) (bool, error) {
	path := filepath.Join(root, shard)
	dir, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	} // An earlier pass emptied this shard.
	if err != nil {
		return false, err
	}
	defer dir.Close()
	for {
		entries, err := dir.ReadDir(128)
		if errors.Is(err, io.EOF) {
			// A small inode-limited mount can fill up on empty shard directories.
			err := os.Remove(path)
			if err == nil {
				return pageCacheHasRoom(root, requested, 5)
			}
			if errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, syscall.EEXIST) {
				return false, nil
			}
			return false, err
		}
		if err != nil {
			return false, err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			name := entry.Name()
			hash, ok := strings.CutSuffix(name, ".bin")
			temp := strings.HasPrefix(name, ".chunk-")
			if !temp && (!ok || !protocol.ValidChunkHash(hash) || hash[:2] != shard) {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				return false, err
			}
			if !info.Mode().IsRegular() || (!temp && !cutoff.IsZero() && info.ModTime().After(cutoff)) {
				continue
			}
			if err := os.Remove(filepath.Join(path, name)); err != nil {
				return false, err
			}
			if ok, err := pageCacheHasRoom(root, requested, 5); ok || err != nil {
				return ok, err
			}
		}
	}
}

// Reclaim only when this cache can return space to the filesystem receiving
// the capture or restore. A cache mounted on another device cannot help it.
func reclaimForWrite(ctx context.Context, l2Root, target string, bytes uint64) bool {
	if l2Root == "" {
		return false
	}
	dir := filepath.Join(l2Root, "page-cache")
	cache, err := os.Stat(dir)
	if err != nil {
		return false
	}
	dst, err := os.Stat(target)
	// A view or its staging directory can fail before the path exists.
	for errors.Is(err, os.ErrNotExist) {
		parent := filepath.Dir(target)
		if parent == target {
			return false
		}
		target = parent
		dst, err = os.Stat(target)
	}
	if err == nil && cache.Sys().(*syscall.Stat_t).Dev == dst.Sys().(*syscall.Stat_t).Dev {
		_, _ = reclaimPageCache(ctx, dir, bytes)
		return true
	}
	return false
}

// Retry operations in private restore directories once, after giving their
// filesystem the space held by optional pages. Other errors go to the caller.
func writeWithPageReclaim(ctx context.Context, root, target string, size uint64, write func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := write()
	if !errors.Is(err, syscall.ENOSPC) || !reclaimForWrite(ctx, root, target, size) {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return write()
}

func (m *Manager) reclaimForCapture(ctx context.Context, raw string) {
	var allocated uint64
	for _, name := range []string{protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.GVisorPagesImg, protocol.RootfsUpperTar} {
		if info, err := os.Stat(filepath.Join(raw, name)); err == nil && info.Mode().IsRegular() {
			allocated += uint64(info.Sys().(*syscall.Stat_t).Blocks) * 512
		}
	}
	reclaimForWrite(ctx, m.cfg.L2CASDir, m.cfg.L2CASDir, allocated)
}

// MaintainPageCache also returns disk space when other workloads fill the
// mount between restore requests. Only the controller runs the periodic sweep.
func (m *Manager) MaintainPageCache(ctx context.Context) {
	if m.cfg.L2CASDir == "" {
		return
	}
	dir := filepath.Join(m.cfg.L2CASDir, "page-cache")
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		if _, err := reclaimPageCache(ctx, dir, 0); err != nil && !errors.Is(err, os.ErrNotExist) && ctx.Err() == nil {
			log.Printf("reclaim downloaded pages: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
