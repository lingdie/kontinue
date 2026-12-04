package arena

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"golang.org/x/sys/unix"
)

// Only one builder can reserve space in this tmpfs, including across controller
// restarts. Warm views can still link already-published pins during a slow fetch.
func lockPinBuilder(ctx context.Context, root string) (*os.File, error) {
	dir, err := os.Open(root)
	if err != nil {
		return nil, err
	}
	var retry *time.Ticker
	for {
		if err = ctx.Err(); err != nil {
			break
		}
		err = unix.Flock(int(dir.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return dir, nil
		}
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if !errors.Is(err, unix.EWOULDBLOCK) {
			break
		}
		if retry == nil {
			retry = time.NewTicker(25 * time.Millisecond)
			defer retry.Stop()
		}
		select {
		case <-retry.C:
		case <-ctx.Done():
		}
	}
	_ = dir.Close()
	return nil, err
}

type verifiedPin struct {
	path  string
	pages FileIdentity
}

func (m *Manager) notePin(id string, pin verifiedPin) {
	now := time.Now()
	_ = os.Chtimes(pin.path, now, now)
	m.mu.Lock()
	m.l1Pinned[id] = pin
	m.mu.Unlock()
}

func (m *Manager) removePin(path string) error {
	if err := os.RemoveAll(path); err != nil {
		return err
	}
	m.mu.Lock()
	for id, pinned := range m.l1Pinned {
		if pinned.path == path {
			delete(m.l1Pinned, id)
		}
	}
	m.mu.Unlock()
	return nil
}

func (m *Manager) linkPin(ctx context.Context, mf *protocol.SnapshotManifest, viewID string) (string, error) {
	key, err := pinPath(m.cfg.L1TmpfsDir, mf)
	if err != nil {
		return "", err
	}
	m.pinMu.RLock()
	defer m.pinMu.RUnlock()
	if info, err := os.Lstat(key); err != nil || !info.IsDir() {
		return "", nil
	}
	view := filepath.Join(m.cfg.L1TmpfsDir, ".views", viewID)
	if err := os.MkdirAll(filepath.Dir(view), 0700); err != nil {
		if errors.Is(err, unix.ENOSPC) {
			return "", nil
		}
		return "", err
	}
	if err := os.Mkdir(view, 0700); err != nil {
		if errors.Is(err, unix.ENOSPC) {
			return "", nil
		}
		return "", err
	}
	if err := cloneDirHardlinks(key, view); err != nil {
		return "", os.RemoveAll(view)
	}
	pin, err := m.verifyPin(ctx, view, key, mf)
	if err != nil {
		if errors.Is(err, storage.ErrBlobIntegrity) {
			m.mu.Lock()
			if m.l1Pinned[mf.SnapshotID].path == key {
				delete(m.l1Pinned, mf.SnapshotID)
			}
			m.mu.Unlock()
		}
		return "", errors.Join(ctx.Err(), os.RemoveAll(view))
	}
	m.trackView(view, &plainDirHandle{dir: view})
	m.notePin(mf.SnapshotID, pin)
	return view, nil
}

// Recheck a page image after a daemon restart, inode replacement, or write.
// Source and view hardlinks have the same data identity. Linking a verified
// file again does not require scanning gigabytes of unchanged template RAM.
func (m *Manager) verifyPin(ctx context.Context, dir, key string, mf *protocol.SnapshotManifest) (verifiedPin, error) {
	if err := ctx.Err(); err != nil {
		return verifiedPin{}, err
	}
	if err := verifyPinnedCore(dir, mf); err != nil {
		return verifiedPin{}, err
	}
	pages, err := os.Open(filepath.Join(dir, protocol.GVisorPagesImg))
	if err != nil {
		return verifiedPin{}, err
	}
	defer pages.Close()
	info, err := pages.Stat()
	if err != nil {
		return verifiedPin{}, err
	}
	if !info.Mode().IsRegular() || info.Size() != mf.PagesImgTotalSize {
		return verifiedPin{}, fmt.Errorf("pinned page image size or type differs for %s: %w", mf.SnapshotID, storage.ErrBlobIntegrity)
	}
	st := info.Sys().(*syscall.Stat_t)
	pin := verifiedPin{path: key, pages: FileIdentity{Device: uint64(st.Dev), Inode: st.Ino, Size: info.Size(), ModifiedNS: info.ModTime().UnixNano()}}
	m.mu.RLock()
	cached := m.l1Pinned[mf.SnapshotID]
	m.mu.RUnlock()
	if cached == pin {
		return pin, nil
	}
	if err := mf.ValidatePageMap(); err != nil {
		return verifiedPin{}, err
	}
	for _, ch := range mf.Chunks {
		if err := ctx.Err(); err != nil {
			return verifiedPin{}, err
		}
		if ch.ZeroChunk {
			if err := verifyZeroRun(pages, ch); err != nil {
				return verifiedPin{}, err
			}
			continue
		}
		src := io.NewSectionReader(pages, ch.Offset, int64(ch.Length))
		if err := storage.CopyVerifiedBlob(io.Discard, src, ch.Blake3Hash, ch.Blake3Hash, int64(ch.Length)); err != nil {
			return verifiedPin{}, err
		}
	}
	after, err := pages.Stat()
	if err != nil {
		return verifiedPin{}, err
	}
	if after.Size() != info.Size() || !after.ModTime().Equal(info.ModTime()) {
		return verifiedPin{}, fmt.Errorf("pinned pages changed during verification: %w", storage.ErrBlobIntegrity)
	}
	return pin, nil
}

func verifyZeroRun(f *os.File, ch protocol.ChunkRef) error {
	end := ch.Offset + int64(ch.Length)
	off, err := unix.Seek(int(f.Fd()), ch.Offset, unix.SEEK_DATA)
	if errors.Is(err, unix.ENXIO) || (err == nil && off >= end) {
		return nil
	}
	// Filesystems without SEEK_DATA can still verify the bytes.
	if err != nil {
		off = ch.Offset
	}
	var buf [32 << 10]byte
	for off < end {
		part := buf[:min(int64(len(buf)), end-off)]
		if _, err := f.ReadAt(part, off); err != nil {
			return err
		}
		if bytes.Count(part, []byte{0}) != len(part) {
			return fmt.Errorf("nonzero bytes in pinned zero chunk %d: %w", ch.Index, storage.ErrBlobIntegrity)
		}
		off += int64(len(part))
	}
	return nil
}

type pinSpace struct{ blocks, inodes uint64 }

func (s pinSpace) fits(need pinSpace) bool {
	return s.blocks >= need.blocks && s.inodes >= need.inodes
}

// Count physical blocks touched by the sparse page file. Short chunks can
// share a filesystem block, and a reused nonzero chunk still occupies space
// at each offset in the materialized pin.
func requiredPinSpace(mf *protocol.SnapshotManifest, block int64) (pinSpace, error) {
	if mf.CheckpointImgSize < 0 || mf.PagesMetaImgSize < 0 || block <= 0 {
		return pinSpace{}, errors.New("invalid pin or filesystem block size")
	}
	blocks := func(n int64) uint64 {
		if n == 0 {
			return 0
		}
		return uint64((n-1)/block + 1)
	}
	need := pinSpace{blocks: blocks(mf.CheckpointImgSize) + blocks(mf.PagesMetaImgSize), inodes: 4}
	var end uint64
	for _, ch := range mf.Chunks {
		if ch.ZeroChunk {
			continue
		}
		first := max(end, uint64(ch.Offset/block))
		end = blocks(ch.Offset + int64(ch.Length))
		need.blocks += end - first
	}
	return need, nil
}

type cachedPin struct {
	path  string
	used  time.Time
	space pinSpace
}

// An active or adopted view owns hardlinks to all three files. Check the
// actual link counts so an outstanding view survives a controller restart.
func idlePin(path string, block uint64) (cachedPin, bool, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return cachedPin{}, false, err
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return cachedPin{}, false, err
	}
	if !info.IsDir() || len(entries) != 3 {
		return cachedPin{}, false, nil
	}
	pin := cachedPin{path: path, used: info.ModTime(), space: pinSpace{inodes: 4}}
	for _, entry := range entries {
		switch entry.Name() {
		case protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.GVisorPagesImg:
		default:
			return cachedPin{}, false, nil
		}
		file, err := entry.Info()
		if err != nil {
			return cachedPin{}, false, err
		}
		st := file.Sys().(*syscall.Stat_t)
		if !file.Mode().IsRegular() || st.Nlink != 1 {
			return cachedPin{}, false, nil
		}
		pin.space.blocks += uint64(st.Blocks) * 512 / block
	}
	return pin, true, nil
}

func (m *Manager) makePinSpace(ctx context.Context, mf *protocol.SnapshotManifest) error {
	var fs unix.Statfs_t
	if err := unix.Statfs(m.cfg.L1TmpfsDir, &fs); err != nil {
		return err
	}
	need, err := requiredPinSpace(mf, int64(fs.Bsize))
	if err != nil {
		return err
	}
	// tmpfs with nr_inodes=0 and some overlay filesystems do not meter
	// inodes. A zero total on those mounts is distinct from exhausting a limit.
	if fs.Files == 0 {
		need.inodes = 0
	}
	free := pinSpace{blocks: uint64(fs.Bavail), inodes: uint64(fs.Ffree)}
	if free.fits(need) {
		return nil
	}
	m.pinMu.Lock()
	defer m.pinMu.Unlock()
	entries, err := os.ReadDir(m.cfg.L1TmpfsDir)
	if err != nil {
		return err
	}
	var idle []cachedPin
	total := free
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !e.IsDir() || !protocol.ValidChunkHash(e.Name()) {
			continue
		}
		pin, ok, err := idlePin(filepath.Join(m.cfg.L1TmpfsDir, e.Name()), uint64(fs.Bsize))
		if err != nil {
			return err
		}
		if ok {
			idle = append(idle, pin)
			total.blocks += pin.space.blocks
			total.inodes += pin.space.inodes
		}
	}
	if !total.fits(need) {
		return fmt.Errorf("insufficient reclaimable space for pin %s: %w", mf.SnapshotID, unix.ENOSPC)
	}
	sort.Slice(idle, func(i, j int) bool { return idle[i].used.Before(idle[j].used) })
	for _, pin := range idle {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := m.removePin(pin.path); err != nil {
			return err
		}
		if err := unix.Statfs(m.cfg.L1TmpfsDir, &fs); err != nil {
			return err
		}
		if (pinSpace{blocks: uint64(fs.Bavail), inodes: uint64(fs.Ffree)}).fits(need) {
			return nil
		}
	}
	return fmt.Errorf("pin space was consumed during reclamation: %w", unix.ENOSPC)
}
