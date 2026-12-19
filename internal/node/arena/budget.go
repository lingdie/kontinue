package arena

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/kontinue-sh/kontinue/internal/durablefs"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"golang.org/x/sys/unix"
)

// Budget is a placement watermark. Existing operations retain their ownership
// even when the worker can no longer admit a new lifecycle.
type Budget struct {
	MaxBytes  uint64
	MaxInodes uint64
}

func (b Budget) Enabled() bool { return b.MaxBytes != 0 || b.MaxInodes != 0 }

func (b Budget) Exceeded(size Size) bool {
	return b.MaxBytes != 0 && size.Allocated > b.MaxBytes ||
		b.MaxInodes != 0 && size.Inodes > b.MaxInodes
}

// The CLI and daemon account for exactly the same storage tree.
func (b Budget) ValidateLayout(root, cas, views string) error {
	if b.Enabled() && (filepath.Clean(cas) != filepath.Join(root, "cas") ||
		filepath.Clean(views) != filepath.Join(root, "views")) {
		return errors.New("arena budgets require cas and views under the worker arena root")
	}
	return nil
}

// Limit the remote read cost to 16 pages per sweep. A second walk after
// verification checks for newly active owners and avoids over-eviction when
// concurrent cleanup already put the worker below the configured limits.
const budgetPageBatch = protocol.CaptureReviewLimit

// NextPage advances the bounded scan past unavailable remote objects. The
// cursor is only a scheduling hint and can safely be lost on restart.
func (u *Usage) NextPage() string {
	if u.OverBudget && len(u.Sample) == budgetPageBatch {
		return u.Sample[len(u.Sample)-1]
	}
	return ""
}

func (b Budget) Inspect(ctx context.Context, root, after string) (*Usage, error) {
	return b.inspect(ctx, root, after, "")
}

func (b Budget) inspect(ctx context.Context, root, after, captureAfter string) (*Usage, error) {
	return b.scan(ctx, root, after, captureAfter, nil)
}

func (b Budget) scan(ctx context.Context, root, after, captureAfter string, batch *RetentionBatch) (*Usage, error) {
	report, err := inspectUsage(ctx, root, budgetPageBatch, after, captureAfter, batch)
	if err != nil {
		return nil, err
	}
	if report.incomplete {
		return nil, errors.New("arena usage excludes a foreign storage mount")
	}
	report.OverBudget = b.Exceeded(report.Total)
	return report, nil
}

// ReclaimDownloads never touches captured chunks or publication records.
// A crash needs no deletion journal: each unlink discards only a verified
// remote duplicate and the next sweep measures the actual remaining files.
func (b Budget) ReclaimDownloads(ctx context.Context, root string, remote storage.Backend, before *Usage) (int, error) {
	if !b.Exceeded(before.Total) || len(before.pages) == 0 || remote == nil {
		return 0, nil
	}
	remaining := before.Total
	verified := make(map[string]fs.FileInfo)
	var unavailable error
	for i, info := range before.pages {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		name := before.Sample[i]
		hash := strings.TrimSuffix(filepath.Base(name), ".bin")
		if err := verifyRemotePage(ctx, remote, hash, info.Size()); err != nil {
			if errors.Is(err, storage.ErrObjectNotFound) || errors.Is(err, storage.ErrBlobIntegrity) {
				unavailable = err
				continue
			}
			return 0, err
		}
		verified[name] = info
		remaining.subtractEntry(info)
		if !b.Exceeded(remaining) {
			break
		}
	}
	if len(verified) == 0 {
		return 0, unavailable
	}
	current, err := b.Inspect(ctx, root, before.after)
	if err != nil || !current.OverBudget || len(current.pages) == 0 {
		return 0, err
	}
	// Never hold the cache writer lock over network I/O or a directory walk.
	cache, err := durablefs.LockDirectory(ctx, filepath.Join(root, "cas", "page-cache"))
	if err != nil {
		return 0, err
	}
	defer cache.Close()
	removed := 0
	for i, info := range current.pages {
		original := verified[current.Sample[i]]
		if !samePage(original, info) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return removed, err
		}
		ok, err := unlinkPage(cache, info, 2)
		if err != nil {
			return removed, err
		}
		if ok {
			removed++
			current.Total.subtractEntry(info)
			if !b.Exceeded(current.Total) {
				break
			}
		}
	}
	return removed, nil
}

// Anchor the unlink to the locked cache and a real shard. Revalidation
// protects a page replaced by a downloader between the scan and the lock.
func unlinkPage(cache *os.File, info fs.FileInfo, prefix int) (bool, error) {
	name := info.Name()
	shard, err := unix.Openat(int(cache.Fd()), name[:prefix], unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer unix.Close(shard)
	var stat unix.Stat_t
	if err := unix.Fstatat(shard, name, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	was := info.Sys().(*syscall.Stat_t)
	if stat.Mode&unix.S_IFMT != unix.S_IFREG || stat.Nlink != 1 || stat.Dev != was.Dev || stat.Ino != was.Ino || stat.Size != was.Size {
		return false, nil
	}
	if err := unix.Unlinkat(shard, name, 0); err != nil {
		return false, err
	}
	return true, nil
}

func verifyRemotePage(ctx context.Context, remote storage.Backend, hash string, size int64) error {
	key := storage.ChunkKey(hash)
	reader, err := storage.OpenBlob(ctx, remote, key)
	if err != nil {
		return fmt.Errorf("open remote page: %w", err)
	}
	blob := checkpointBlob{key: key, hash: hash, size: size}
	if err := copyRestoreBlob(ctx, io.Discard, reader, blob); err != nil {
		return fmt.Errorf("verify remote page: %w", err)
	}
	// Only a missing GET may propose an orphan. A failed durability
	// confirmation after a successful read cannot establish absence.
	if err := remote.ConfirmBlob(ctx, key); err != nil {
		return errors.New("cannot confirm remote page durability")
	}
	return ctx.Err()
}
