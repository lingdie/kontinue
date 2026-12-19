package arena

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"golang.org/x/sys/unix"
)

// Advance independent cursors even when a page contains only live entries.
// The sampler owns these cursors. Losing them only restarts the scan.
type RetentionCursor struct {
	snapshot, release string
}

type RetentionBatch struct {
	Snapshots   map[string]*SnapshotCandidate
	Releases    []fs.FileInfo
	after, next RetentionCursor
	cursor      *RetentionCursor
	dirs        int
}

type SnapshotCandidate struct {
	dir   fs.FileInfo
	files map[string]fs.FileInfo
}

func (b Budget) InspectRetention(ctx context.Context, root, after string, cursor *RetentionCursor) (*Usage, *RetentionBatch, error) {
	batch := &RetentionBatch{cursor: cursor, after: *cursor, Snapshots: make(map[string]*SnapshotCandidate)}
	report, err := b.scan(ctx, root, after, "", batch)
	if err != nil || report.Busy || report.SkippedMounts != 0 {
		return report, nil, err
	}
	return report, batch, nil
}

// Advance only when the sampler consumes this page. A tick spent waiting
// for a previous approval or applying it must not skip the next page.
func (b *RetentionBatch) Advance() {
	*b.cursor = b.next
}

func (b *RetentionBatch) observe(name string, info fs.FileInfo, links uint64) {
	if id, ok := strings.CutPrefix(name, "cas/snapshots/"); ok {
		id, file, child := strings.Cut(id, "/")
		if !child {
			if info.IsDir() && protocol.ValidSnapshotID(id) && id > b.after.snapshot && b.dirs < protocol.SnapshotReviewLimit {
				b.Snapshots[id] = &SnapshotCandidate{dir: info, files: make(map[string]fs.FileInfo)}
				b.dirs++
				if b.dirs == protocol.SnapshotReviewLimit {
					b.next.snapshot = id
				}
			}
			return
		}
		if c := b.Snapshots[id]; c != nil {
			switch file {
			case protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.RootfsUpperTar, protocol.ManifestFileName:
				if info.Mode().IsRegular() && links == 1 {
					c.files[file] = info
					return
				}
			}
			delete(b.Snapshots, id) // unknown file, nested directory or shared inode
		}
		return
	}
	if name != "cas/scratch/ownership/"+info.Name() || !info.Mode().IsRegular() || links != 1 || info.Name() <= b.after.release || len(b.Releases) >= protocol.ReleaseReviewLimit {
		return
	}
	key, suffix, _ := strings.Cut(info.Name(), ".")
	if protocol.ValidChunkHash(key) && (suffix == "receipt" || suffix == "retired") {
		b.Releases = append(b.Releases, info)
		if len(b.Releases) == protocol.ReleaseReviewLimit {
			b.next.release = info.Name()
		}
	}
}

// Retirement is final in metadata. Also require a missing remote manifest:
// an outage, a conflicting store or a local fallback alias must retain data.
func (m *Manager) ReclaimSnapshot(ctx context.Context, id string, candidate *SnapshotCandidate, deadline time.Time) (int, error) {
	if candidate == nil || candidate.dir.Name() != id || !protocol.ValidSnapshotID(id) || m.cfg.RemoteStore == nil {
		return 0, nil
	}
	g := &m.captureGC
	g.mu.Lock()
	generation, active := g.generation, g.active
	g.mu.Unlock()
	if active != 0 {
		return 0, nil
	}
	if _, err := m.cfg.RemoteStore.GetManifest(ctx, id); !errors.Is(err, storage.ErrObjectNotFound) {
		return 0, err
	}
	if len(candidate.files) != 0 {
		if candidate.files[protocol.ManifestFileName] == nil {
			return 0, nil
		}
		mf, err := m.LoadLocalManifest(id)
		if err != nil || mf.ValidateCheckpoint() != nil {
			return 0, nil
		}
		sizes := make(map[string]int64)
		for _, a := range checkpointArtifacts(mf) {
			sizes[filepath.Base(a.key)] = a.size
		}
		for name, info := range candidate.files {
			if size, ok := sizes[name]; name != protocol.ManifestFileName && (!ok || info.Size() != size) {
				return 0, nil
			}
		}
	}

	// Writers enter protect before reusing any existing inode. Keep storage
	// and manifest reads outside the lock and only unlink verified names.
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active != 0 || generation != g.generation || !time.Now().Before(deadline) {
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	parent, err := os.OpenFile(filepath.Join(m.cfg.L2CASDir, "snapshots"), os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return 0, err
	}
	defer parent.Close()
	fd, err := unix.Openat(int(parent.Fd()), id, unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_RDONLY, 0)
	if err != nil {
		return 0, err
	}
	dir := os.NewFile(uintptr(fd), id)
	defer dir.Close()
	now, err := dir.Stat()
	if err != nil || !samePage(candidate.dir, now) {
		return 0, err
	}
	names, err := dir.Readdirnames(5)
	if len(names) != len(candidate.files) || (err != nil && !errors.Is(err, io.EOF)) {
		return 0, nil
	}
	for _, name := range names {
		expected := candidate.files[name]
		var st unix.Stat_t
		if expected == nil || unix.Fstatat(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW) != nil {
			return 0, nil
		}
		old := expected.Sys().(*syscall.Stat_t)
		if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 || st.Dev != old.Dev || st.Ino != old.Ino || st.Size != old.Size || st.Mtim.Sec != expected.ModTime().Unix() || int64(st.Mtim.Nsec) != int64(expected.ModTime().Nanosecond()) {
			return 0, nil
		}
	}
	// Manifest last. A stopped sweep leaves a verifiable subset or an
	// empty directory that the next approved scan can finish removing.
	removed := 0
	for _, name := range []string{protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.RootfsUpperTar, protocol.ManifestFileName} {
		if candidate.files[name] != nil {
			if err := unix.Unlinkat(fd, name, 0); err != nil {
				return removed, err
			}
			removed++
		}
	}
	if err := unix.Unlinkat(int(parent.Fd()), id, unix.AT_REMOVEDIR); err != nil {
		return removed, err
	}
	return removed + 1, nil
}
