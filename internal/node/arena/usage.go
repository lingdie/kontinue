package arena

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"
	"syscall"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

// Size counts distinct inodes, their allocated blocks and regular file lengths.
type Size struct {
	Inodes    uint64 `json:"inodes"`
	Allocated uint64 `json:"allocatedBytes"`
	Logical   uint64 `json:"logicalBytes"`
}

func (s *Size) add(info fs.FileInfo, stat *syscall.Stat_t) {
	s.Inodes++
	s.Allocated += uint64(stat.Blocks) * 512
	if info.Mode().IsRegular() {
		s.Logical += uint64(info.Size())
	}
}

// Usage describes one walk of the worker Arena. Candidates are estimates,
// never authorization to unlink files.
type Usage struct {
	Total              Size            `json:"total"`
	Groups             map[string]Size `json:"groups"`
	SharedLinks        uint64          `json:"duplicateLinks"`
	SkippedMounts      uint64          `json:"skippedMounts"`
	Busy               bool            `json:"busy"`
	CacheCandidates    Size            `json:"cacheCandidates"`
	Sample             []string        `json:"sample,omitempty"`
	CaptureCandidates  Size            `json:"captureCandidates"`
	CaptureSample      []string        `json:"captureSample,omitempty"`
	EmptyCaptureShards uint64          `json:"emptyCaptureShards"`
	OverBudget         bool            `json:"overBudget"`

	after       string
	incomplete  bool
	pages       []fs.FileInfo
	captured    []fs.FileInfo
	emptyShards []fs.FileInfo
}

func category(name string) string {
	switch {
	case name == "cas/page-cache" || strings.HasPrefix(name, "cas/page-cache/"):
		return "downloadedPages"
	case name == "cas/cas/chunks" || strings.HasPrefix(name, "cas/cas/chunks/"):
		return "capturedChunks"
	case name == "cas/snapshots" || strings.HasPrefix(name, "cas/snapshots/"):
		return "snapshots"
	case name == "views" || strings.HasPrefix(name, "views/"):
		return "views"
	case strings.HasPrefix(name, "cas/scratch/ownership/"):
		if strings.HasSuffix(name, ".receipt") || strings.HasSuffix(name, ".retired") {
			return "releaseRecords"
		}
		return "claims"
	case strings.HasPrefix(name, "cas/scratch/raw-captures/"):
		return "captures"
	case name == "base-rootfs" || strings.HasPrefix(name, "base-rootfs/"):
		return "images"
	default:
		return "other"
	}
}

// Only downloaded pages are replaceable by construction. The inventory never
// grants deletion authority, even if a captured chunk looks unreferenced.
func downloadedPage(name string) bool {
	hash, ok := strings.CutSuffix(path.Base(name), ".bin")
	return ok && protocol.ValidChunkHash(hash) && name == "cas/page-cache/"+hash[:2]+"/"+hash+".bin"
}

// InspectUsage stays on the Arena device. It never enters virtual page mounts.
func InspectUsage(ctx context.Context, dir string, sample int) (*Usage, error) {
	return inspectUsage(ctx, dir, sample, "", "", nil)
}

func inspectUsage(ctx context.Context, dir string, sample int, after, afterCapture string, batch *RetentionBatch) (*Usage, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("open arena root: %w", err)
	}
	defer root.Close()
	for _, name := range []string{"cas", "views"} {
		info, err := root.Lstat(name)
		if err != nil || !info.IsDir() {
			return nil, fmt.Errorf("arena requires a real %s directory", name)
		}
	}
	report := &Usage{after: after, Groups: make(map[string]Size)}
	links := make(map[[2]uint64]bool)
	// WalkDir visits children immediately after their parent. Remember only
	// the last canonical shard to identify empty ones without extra reads.
	var shard fs.FileInfo
	finishShard := func(next string) {
		if shard != nil && !strings.HasPrefix(next, "cas/cas/chunks/"+shard.Name()+"/") {
			report.EmptyCaptureShards++
			if len(report.emptyShards) < sample {
				report.emptyShards = append(report.emptyShards, shard)
			}
		}
		shard = nil
	}
	var device uint64
	err = fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil {
			return walkErr
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return errors.New("filesystem lacks inode accounting")
		}
		kind := category(name)
		unknownOwner := (name == "cas/scratch" || name == "cas/scratch/ownership" || name == "cas/scratch/raw-captures") && !entry.IsDir()
		if unknownOwner || kind == "claims" || kind == "captures" || strings.HasPrefix(name, "views/") {
			report.Busy = true
			if batch != nil {
				batch.observeOwner(dir, name, kind, info, stat, unknownOwner, device != uint64(stat.Dev))
			}
		}
		if name == "." {
			device = uint64(stat.Dev)
		}
		if device != uint64(stat.Dev) {
			if !strings.HasPrefix(name, "views/") {
				report.incomplete = true
			}
			// An ArenaFS mount describes virtual data and reading it could
			// fault pages into the very cache we are inspecting.
			report.SkippedMounts++
			if entry.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if batch != nil {
			batch.observe(name, info, uint64(stat.Nlink))
		}
		finishShard(name)
		if entry.IsDir() && name == "cas/cas/chunks/"+info.Name() && len(info.Name()) == 4 && strings.Trim(info.Name(), "0123456789abcdef") == "" {
			shard = info
		}
		if !entry.IsDir() && stat.Nlink > 1 {
			key := [2]uint64{uint64(stat.Dev), stat.Ino}
			if links[key] {
				report.SharedLinks++
				return nil
			}
			links[key] = true
		}
		report.Total.add(info, stat)
		size := report.Groups[kind]
		size.add(info, stat)
		report.Groups[kind] = size
		if !info.Mode().IsRegular() || stat.Nlink != 1 || info.Size() <= 0 || info.Size() > protocol.DefaultChunkSize {
			return nil
		}
		if kind == "capturedChunks" {
			hash, ok := strings.CutSuffix(info.Name(), ".bin")
			if ok && protocol.ValidChunkHash(hash) && name == "cas/"+storage.ChunkKey(hash) {
				report.CaptureCandidates.add(info, stat)
				if name > afterCapture && len(report.captured) < sample {
					report.captured = append(report.captured, info)
					report.CaptureSample = append(report.CaptureSample, name)
				}
			}
		}
		if kind == "downloadedPages" && downloadedPage(name) {
			report.CacheCandidates.add(info, stat)
			if name > after && len(report.Sample) < sample {
				report.Sample = append(report.Sample, name)
				report.pages = append(report.pages, info)
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan arena: %w", err)
	}
	finishShard("")
	// An active or incomplete claim can refer to pages absent from published
	// manifests. Withhold the entire estimate while the node is in use.
	if report.Busy || report.SkippedMounts != 0 {
		report.emptyShards = nil
		report.EmptyCaptureShards = 0
		report.CaptureCandidates = Size{}
		report.captured = nil
		report.CaptureSample = nil
		report.CacheCandidates = Size{}
		report.Sample = nil
		report.pages = nil
	}
	return report, nil
}
