package arena

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

type failedManifestRead struct{ storage.Backend }

func (failedManifestRead) GetManifest(context.Context, string) (*protocol.SnapshotManifest, error) {
	return nil, errors.New("offline")
}

func TestSnapshotRetention(t *testing.T) {
	for _, fault := range []string{"retired", "partial", "empty", "remote-live", "offline", "corrupt", "unknown", "link", "symlink", "changed", "busy", "writer", "expired", "cancel"} {
		t.Run(fault, func(t *testing.T) {
			f, m, _ := captureFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			mf := &protocol.SnapshotManifest{SnapshotID: "retired", SchemaVersion: 1, ChunkSize: protocol.DefaultChunkSize, RootfsUpperTarHash: f.hash, RootfsUpperTarSize: int64(len(f.data))}
			if err := m.writeCheckpointManifest(mf); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(f.root, "cas", "snapshots", mf.SnapshotID)
			layer := filepath.Join(dir, protocol.RootfsUpperTar)
			manifest := filepath.Join(dir, protocol.ManifestFileName)
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			must(os.WriteFile(layer, f.data, 0600))
			want := 0
			deadline := time.Now().Add(time.Minute)
			switch fault {
			case "retired":
				want = 3
			case "partial":
				must(os.Remove(layer))
				want = 2
			case "empty":
				must(os.Remove(layer))
				must(os.Remove(manifest))
				want = 1
			case "remote-live":
				_, err := f.remote.PutManifest(ctx, mf.SnapshotID, mf)
				must(err)
			case "offline":
				m.cfg.RemoteStore = failedManifestRead{Backend: f.remote}
			case "corrupt":
				must(os.WriteFile(manifest, []byte("{"), 0600))
			case "unknown":
				must(os.WriteFile(filepath.Join(dir, "private"), f.data, 0600))
			case "link":
				must(os.Link(layer, filepath.Join(f.root, "keep")))
			case "symlink":
				must(os.Remove(layer))
				must(os.Symlink(f.page, layer))
			case "busy":
				must(os.WriteFile(filepath.Join(f.root, "cas", "scratch", "ownership", "claim.json"), f.data, 0600))
			case "writer":
				defer m.captureGC.protect()()
			case "expired":
				deadline = time.Now().Add(-time.Second)
			}
			_, batch, err := f.limits.InspectRetention(ctx, f.root, "", &RetentionCursor{})
			must(err)
			if fault == "busy" {
				if batch != nil {
					t.Fatal("claim allowed retirement")
				}
				return
			}
			if fault == "changed" {
				must(writeAtomicFile(layer, f.data))
			}
			if fault == "cancel" {
				cancel()
			}
			removed, err := m.ReclaimSnapshot(ctx, mf.SnapshotID, batch.Snapshots[mf.SnapshotID], deadline, func() bool { return true })
			if (err != nil) != (fault == "offline" || fault == "cancel") || removed != want {
				t.Fatalf("removed=%d error=%v", removed, err)
			}
			if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) != (want > 0) {
				t.Fatalf("directory: %v", err)
			}
			if want == 0 {
				for _, path := range []string{layer, manifest} {
					_, err := os.Lstat(path)
					must(err)
				}
			}
		})
	}
}

func TestRetentionCursorWaitsForConsumption(t *testing.T) {
	f := newBudgetFixture(t)
	for i := range protocol.SnapshotReviewLimit + 1 {
		if err := os.Mkdir(filepath.Join(f.root, "cas", "snapshots", fmt.Sprintf("id-%03d", i)), 0700); err != nil {
			t.Fatal(err)
		}
	}
	c := &RetentionCursor{}
	scan := func() *RetentionBatch {
		_, batch, err := f.limits.InspectRetention(t.Context(), f.root, "", c)
		if err != nil || batch == nil {
			t.Fatal(err)
		}
		return batch
	}
	first := scan()
	if len(first.Snapshots) != protocol.SnapshotReviewLimit || scan().Snapshots["id-000"] == nil {
		t.Fatal("unconsumed entries skipped")
	}
	first.Advance()
	second := scan()
	if len(second.Snapshots) != 1 || second.Snapshots[fmt.Sprintf("id-%03d", protocol.SnapshotReviewLimit)] == nil {
		t.Fatal("page did not advance")
	}
	second.Advance()
	if scan().Snapshots["id-000"] == nil {
		t.Fatal("cursor did not wrap")
	}
}

func TestRetentionViewMount(t *testing.T) {
	m := &Manager{cfg: ManagerConfig{ViewsDir: "/arena/views", L1TmpfsDir: "/pins"}}
	path := "/arena/views/guest"
	id := FileIdentity{Device: 42, Inode: 0}
	batch := &RetentionBatch{views: map[string]retentionView{path: {directory: id, mounted: true}}}
	registered := &ViewIdentity{Directory: id, ArenaFS: true}
	if !batch.MatchViews(m, map[string]*ViewIdentity{path: registered, "/pins/.views/active": {}}) {
		t.Fatal("registered ArenaFS and L1 views blocked retirement")
	}
	for name, claims := range map[string]map[string]*ViewIdentity{
		"unknown":    nil,
		"plain":      {path: {Directory: id}},
		"replaced":   {path: {Directory: FileIdentity{Device: 43}, ArenaFS: true}},
		"wrong-root": {path: registered, "/another/view": {}},
		"missing":    {path: registered, "/arena/views/missing": {}},
	} {
		if batch.MatchViews(m, claims) {
			t.Errorf("accepted %s view", name)
		}
	}
}

func TestRetentionBusyScanKeepsPagesAndChunks(t *testing.T) {
	f := newBudgetFixture(t)
	f.publish(t, f.data)
	ctx := t.Context()
	if idle := f.inspect(t); len(idle.pages) != 1 || len(idle.captured) != 1 {
		t.Fatal("missing eviction candidates in idle fixture")
	}
	// Only the hydrator can validate the contents. A canonical claim name
	// is enough for a retention review, never for budget eviction.
	claim := filepath.Join(f.root, "cas", "scratch", "ownership", f.hash+".json")
	if err := os.WriteFile(claim, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	usage, batch, err := f.limits.InspectRetention(ctx, f.root, "", &RetentionCursor{})
	if err != nil || batch == nil || len(batch.Claims) != 1 {
		t.Fatal("claim was not passed to the hydrator", err)
	}
	if !usage.Busy || !usage.OverBudget || len(usage.pages)+len(usage.captured) != 0 ||
		usage.CaptureCandidates.Inodes+usage.CacheCandidates.Inodes != 0 {
		t.Fatal("retention made a busy node eligible for budget eviction")
	}
	if err := os.Link(claim, filepath.Join(f.root, "linked")); err != nil {
		t.Fatal(err)
	}
	if _, batch, err := f.limits.InspectRetention(ctx, f.root, "", &RetentionCursor{}); err != nil || batch != nil {
		t.Fatal("shared claim allowed retirement", err)
	}
}
