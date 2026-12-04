package arena

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/durablefs"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestRequiredPinSpaceCountsSparseBlocks(t *testing.T) {
	mf := &protocol.SnapshotManifest{CheckpointImgSize: 4097, PagesMetaImgSize: 1,
		Chunks: []protocol.ChunkRef{{Length: 3000}, {Offset: 3000, Length: 3000, ZeroChunk: true},
			{Offset: 6000, Length: 3000}, {Offset: 9000, Length: 300, ReusedFromParent: true}}}
	got, err := requiredPinSpace(mf, 4096)
	if err != nil || got != (pinSpace{blocks: 6, inodes: 4}) {
		t.Fatalf("required space = %+v, %v", got, err)
	}
}

func TestPinBuilderCancellationPreservesOwnedDraft(t *testing.T) {
	m, err := NewManager(ManagerConfig{L1TmpfsDir: t.TempDir(), L2CASDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	build, err := durablefs.LockDirectory(t.Context(), m.cfg.L1TmpfsDir)
	if err != nil {
		t.Fatal(err)
	}
	defer build.Close()
	draft := filepath.Join(m.cfg.L1TmpfsDir, ".pin-building")
	if err := os.Mkdir(draft, 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := m.PrewarmToL1Tmpfs(ctx, &protocol.SnapshotManifest{SnapshotID: "new"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("competing prewarm: %v", err)
	}
	if _, err := os.Stat(draft); err != nil {
		t.Fatal("canceled waiter removed another builder's draft", err)
	}
}

// Run on a dedicated 8 MiB tmpfs to exercise the real allocator and application paths.
func TestPinReclamationOnSmallTmpfs(t *testing.T) {
	base := os.Getenv("KONTINUE_TEST_PIN_TMPFS")
	if base == "" {
		t.Skip("set KONTINUE_TEST_PIN_TMPFS to a dedicated 8 MiB tmpfs")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(base, &fs); err != nil || uint64(fs.Blocks)*uint64(fs.Bsize) != 8<<20 {
		t.Fatalf("test requires an 8 MiB filesystem: %v", err)
	}
	root, err := os.MkdirTemp(base, "pins-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	cfg := ManagerConfig{L1TmpfsDir: root, L2CASDir: t.TempDir(), ViewsDir: t.TempDir()}
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ctx := t.Context()
	type snapshot struct {
		mf  *protocol.SnapshotManifest
		pin string
	}
	capture := func(id string, size int) snapshot {
		t.Helper()
		raw := t.TempDir()
		for name, body := range map[string][]byte{protocol.GVisorCheckpointImg: []byte("sentry"), protocol.GVisorPagesMetaImg: {}, protocol.GVisorPagesImg: bytes.Repeat([]byte(id[:1]), size)} {
			if err := os.WriteFile(filepath.Join(raw, name), body, 0600); err != nil {
				t.Fatal(err)
			}
		}
		mf, _, err := m.IngestRawCheckpoint(ctx, IngestOptions{SnapshotID: id, Kind: protocol.SnapshotKindSessionSuspend, RawCheckpointDir: raw})
		if err != nil {
			t.Fatal(err)
		}
		path, err := pinPath(root, mf)
		if err != nil {
			t.Fatal(err)
		}
		return snapshot{mf, path}
	}
	warm := func(s snapshot) {
		t.Helper()
		if _, err := m.PrewarmToL1Tmpfs(ctx, s.mf); err != nil {
			t.Fatal(err)
		}
	}
	a, b, c, d := capture("active", 2<<20), capture("older", 2<<20), capture("recent", 2<<20), capture("next", 2<<20)
	warm(a)
	warm(b)
	warm(c)
	view, tier, copied, err := m.PrepareRestoreView(ctx, a.mf, "clone")
	if err != nil || tier != TierL1Tmpfs || copied != 0 {
		t.Fatalf("open warm view: %s, %d, %v", tier, copied, err)
	}
	for i, s := range []snapshot{a, b, c} {
		used := time.Unix(1000+int64(i), 0)
		if err := os.Chtimes(s.pin, used, used); err != nil {
			t.Fatal(err)
		}
	}
	// A daemon stopped while materializing this draft. Its unpublished
	// allocation must not prevent the next request from reclaiming idle pins.
	draft := filepath.Join(root, ".pin-building")
	if err := os.Mkdir(draft, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(draft, "backing"), make([]byte, 1<<20), 0600); err != nil {
		t.Fatal(err)
	}
	warm(d)
	if _, err := os.Lstat(b.pin); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("idle least recently used pin was not evicted: %v", err)
	}
	l1 := m.PinnedSnapshotIDs()
	if len(l1) != 3 || slices.Contains(l1, b.mf.SnapshotID) {
		t.Fatalf("heartbeat reported evicted pin: %v", l1)
	}
	// Restart with empty in-memory maps. The hardlinked view still protects its pin.
	restarted, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	tooLarge := capture("large", 7<<20)
	if _, err := restarted.PrewarmToL1Tmpfs(ctx, tooLarge.mf); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("oversized pin: %v", err)
	}
	for _, s := range []snapshot{a, c, d} {
		if _, err := os.Stat(s.pin); err != nil {
			t.Fatal("unfulfillable admission evicted a useful pin", err)
		}
	}
	bytesAfter, err := os.ReadFile(filepath.Join(view, protocol.GVisorPagesImg))
	if err != nil || !bytes.Equal(bytesAfter, bytes.Repeat([]byte("a"), 2<<20)) {
		t.Fatalf("active view damaged: %v", err)
	}
	if err := m.ReleaseView(view); err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.PrewarmToL1Tmpfs(ctx, tooLarge.mf); err != nil {
		t.Fatalf("released view still occupied the cache: %v", err)
	}
	view, tier, _, err = restarted.PrepareRestoreView(ctx, b.mf, "evicted")
	if err != nil || tier != TierL2NVMe {
		t.Fatalf("evicted snapshot did not restore from L2: %s, %v", tier, err)
	}
	body, err := os.ReadFile(filepath.Join(view, protocol.GVisorPagesImg))
	if err != nil || !bytes.Equal(body, bytes.Repeat([]byte("o"), 2<<20)) {
		t.Fatalf("evicted snapshot restore mismatch: %v", err)
	}
}

// Leave just enough tmpfs inodes to publish one pin. A restore must still
// run from L2 when creating the hardlinked view would exceed the inode limit.
func TestPinRestoreOnInodeExhaustion(t *testing.T) {
	base := os.Getenv("KONTINUE_TEST_PIN_INODES")
	if base == "" {
		t.Skip("set KONTINUE_TEST_PIN_INODES to a dedicated tmpfs with 16 inodes")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(base, &fs); err != nil || fs.Files != 16 {
		t.Fatalf("test requires a filesystem with 16 inodes: %v", err)
	}
	root, err := os.MkdirTemp(base, "pins-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	m, err := NewManager(ManagerConfig{L1TmpfsDir: root, L2CASDir: t.TempDir(), ViewsDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	raw := t.TempDir()
	for name, value := range map[string]string{protocol.GVisorCheckpointImg: "checkpoint", protocol.GVisorPagesMetaImg: "metadata", protocol.GVisorPagesImg: "guest memory"} {
		if err := os.WriteFile(filepath.Join(raw, name), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	mf, _, err := m.IngestRawCheckpoint(t.Context(), IngestOptions{SnapshotID: "inode-limit", Kind: protocol.SnapshotKindSessionSuspend, RawCheckpointDir: raw})
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Statfs(root, &fs); err != nil {
		t.Fatal(err)
	}
	for i := 4; i < int(fs.Ffree); i++ {
		if err := os.WriteFile(filepath.Join(root, fmt.Sprint(i)), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	pin, err := m.PrewarmToL1Tmpfs(t.Context(), mf)
	if err != nil {
		t.Fatal(err)
	}
	view, tier, _, err := m.PrepareRestoreView(t.Context(), mf, "no-inodes")
	if err != nil || tier != TierL2NVMe {
		t.Fatalf("restore with no available inodes: %s, %v", tier, err)
	}
	defer m.ReleaseView(view)
	for _, path := range []string{pin, view} {
		got, err := os.ReadFile(filepath.Join(path, protocol.GVisorPagesImg))
		if err != nil || string(got) != "guest memory" {
			t.Fatalf("restored pages = %q, %v", got, err)
		}
	}
}

func TestPinRejectsSameLengthPageDamage(t *testing.T) {
	cfg := ManagerConfig{L1TmpfsDir: t.TempDir(), L2CASDir: t.TempDir(), ViewsDir: t.TempDir()}
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	raw := t.TempDir()
	pages := make([]byte, 2*protocol.DefaultChunkSize)
	copy(pages, "checkpoint memory")
	for name, body := range map[string][]byte{protocol.GVisorCheckpointImg: []byte("sentry"), protocol.GVisorPagesMetaImg: []byte("meta"), protocol.GVisorPagesImg: pages} {
		if err := os.WriteFile(filepath.Join(raw, name), body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	mf, _, err := m.IngestRawCheckpoint(t.Context(), IngestOptions{SnapshotID: "test-pages", Kind: protocol.SnapshotKindSessionSuspend, RawCheckpointDir: raw})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		offset  int64
		restart bool
	}{
		{"overwritten allocated page", 0, false},
		{"data in zero run after restart", protocol.DefaultChunkSize + 4096, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pin, err := m.PrewarmToL1Tmpfs(t.Context(), mf)
			if err != nil {
				t.Fatal(err)
			}
			if tc.restart {
				age := time.Unix(100, 0)
				if err := os.Chtimes(pin, age, age); err != nil {
					t.Fatal(err)
				}
				restarted, err := NewManager(cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer restarted.Close()
				if err := restarted.RestorePinnedIndex(t.Context()); err != nil {
					t.Fatal(err)
				}
				if !slices.Contains(restarted.PinnedSnapshotIDs(), mf.SnapshotID) {
					t.Fatal("restarted worker failed to advertise its verified warm pin")
				}
				info, err := os.Stat(pin)
				if err != nil || !info.ModTime().Equal(age) {
					t.Fatalf("pin discovery changed eviction age: %v, %v", info, err)
				}
			}
			pagePath := filepath.Join(pin, protocol.GVisorPagesImg)
			f, err := os.OpenFile(pagePath, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteAt([]byte{'!'}, tc.offset); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			used := time.Unix(100, 0)
			if err := os.Chtimes(pagePath, used, used); err != nil {
				t.Fatal(err)
			}
			current := m
			if tc.restart {
				current, err = NewManager(cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer current.Close()
				if err := current.RestorePinnedIndex(t.Context()); err != nil {
					t.Fatal(err)
				}
				if slices.Contains(current.PinnedSnapshotIDs(), mf.SnapshotID) {
					t.Fatal("restarted worker advertised a corrupt pin")
				}
			}
			view, tier, _, err := current.PrepareRestoreView(t.Context(), mf, "fallback")
			if err != nil || tier != TierL2NVMe {
				t.Fatalf("damaged pin admitted: %s, %v", tier, err)
			}
			defer current.ReleaseView(view)
			l1 := current.PinnedSnapshotIDs()
			if slices.Contains(l1, mf.SnapshotID) {
				t.Fatalf("heartbeat advertised damaged pin: %v", l1)
			}
			actual, err := os.ReadFile(filepath.Join(view, protocol.GVisorPagesImg))
			if err != nil || !bytes.Equal(actual, pages) {
				t.Fatalf("fallback guest pages differ: %v", err)
			}
			if _, err := current.PrewarmToL1Tmpfs(t.Context(), mf); err != nil {
				t.Fatal(err)
			}
			view, tier, copied, err := current.PrepareRestoreView(t.Context(), mf, "validated")
			if err != nil || tier != TierL1Tmpfs || copied != 0 {
				t.Fatalf("rebuilt pin: %s, %d, %v", tier, copied, err)
			}
			defer current.ReleaseView(view)
			actual, err = os.ReadFile(filepath.Join(view, protocol.GVisorPagesImg))
			if err != nil || !bytes.Equal(actual, pages) {
				t.Fatalf("rebuilt guest pages differ: %v", err)
			}
		})
	}
}

func TestRecoverPinnedActivationsAcrossClaimPublication(t *testing.T) {
	cfg := ManagerConfig{L1TmpfsDir: t.TempDir(), L2CASDir: t.TempDir(), ViewsDir: t.TempDir()}
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	raw := t.TempDir()
	for _, name := range []string{protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.GVisorPagesImg} {
		if err := os.WriteFile(filepath.Join(raw, name), []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	mf, _, err := m.IngestRawCheckpoint(t.Context(), IngestOptions{SnapshotID: "claim-crash", Kind: protocol.SnapshotKindSessionSuspend, RawCheckpointDir: raw})
	if err != nil {
		t.Fatal(err)
	}
	if path, _, err := m.StagePinnedActivation(t.Context(), mf); err != nil || path != "" {
		t.Fatalf("unpinned source: %s, %v", path, err)
	}
	if _, err := m.PrewarmToL1Tmpfs(t.Context(), mf); err != nil {
		t.Fatal(err)
	}
	beforeClaim, _, err := m.StagePinnedActivation(t.Context(), mf)
	if err != nil || beforeClaim == "" {
		t.Fatal("unclaimed view", err)
	}
	afterClaim, identity, err := m.StagePinnedActivation(t.Context(), mf)
	if err != nil || afterClaim == "" {
		t.Fatal("claimed view", err)
	}
	legacy, _, _, err := m.PrepareRestoreView(t.Context(), mf, "older-view")
	if err != nil {
		t.Fatal(err)
	}

	replacement, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	id := filepath.Base(afterClaim)
	for range 2 {
		if err := replacement.RecoverActivationPins(map[string]bool{id: true}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(beforeClaim); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unclaimed hardlinks survived: %v", err)
	}
	if _, err := os.Stat(legacy); err != nil {
		t.Fatalf("lost prior-format view: %v", err)
	}
	if err := replacement.AdoptView(id, afterClaim, identity); err != nil {
		t.Fatal(err)
	}
	if err := replacement.ConfirmReleaseView(id, afterClaim, identity); err != nil {
		t.Fatal(err)
	}
}
