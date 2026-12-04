package arena

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"golang.org/x/sys/unix"
	"lukechampine.com/blake3"
)

func captureEngine(t *testing.T, engine string) string {
	t.Helper()
	if engine == "go" {
		return ""
	}
	helper := filepath.Join("..", "..", "..", "bin", "kontinue-arena-helper")
	if _, err := os.Stat(helper); errors.Is(err, os.ErrNotExist) {
		t.Skip("build the Rust helper with make build-rust")
	} else if err != nil {
		t.Fatal(err)
	}
	return helper
}

func TestIngestRequiresArtifactsForRequestedRestoreMode(t *testing.T) {
	for _, engine := range []string{"go", "rust"} {
		t.Run(engine, func(t *testing.T) {
			helper := captureEngine(t, engine)
			for _, tc := range []struct {
				name      string
				omit      map[string]bool
				layerOnly bool
				valid     bool
			}{
				{name: "complete", valid: true},
				{name: "missing-state", omit: map[string]bool{protocol.GVisorCheckpointImg: true}},
				{name: "missing-page-metadata", omit: map[string]bool{protocol.GVisorPagesMetaImg: true}},
				{name: "missing-pages", omit: map[string]bool{protocol.GVisorPagesImg: true}},
				{name: "layer-instead-of-memory", omit: map[string]bool{protocol.GVisorCheckpointImg: true, protocol.GVisorPagesMetaImg: true, protocol.GVisorPagesImg: true}},
				{name: "explicit-layer", layerOnly: true, valid: true, omit: map[string]bool{protocol.GVisorCheckpointImg: true, protocol.GVisorPagesMetaImg: true, protocol.GVisorPagesImg: true}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx := t.Context()
					remote, err := storage.NewLocalFSBackend(t.TempDir())
					if err != nil {
						t.Fatal(err)
					}
					cfg := ManagerConfig{L1TmpfsDir: t.TempDir(), L2CASDir: t.TempDir(), ViewsDir: t.TempDir(), RemoteStore: remote, RustArenaHelper: helper}
					m, err := NewManager(cfg)
					if err != nil {
						t.Fatal(err)
					}
					defer m.Close()
					raw := t.TempDir()
					for name, body := range map[string]string{protocol.GVisorCheckpointImg: "sentry", protocol.GVisorPagesMetaImg: "", protocol.GVisorPagesImg: "", protocol.RootfsUpperTar: "layer"} {
						if !tc.omit[name] {
							if err := os.WriteFile(filepath.Join(raw, name), []byte(body), 0600); err != nil {
								t.Fatal(err)
							}
						}
					}
					staged := false
					mf, _, err := m.IngestRawCheckpoint(ctx, IngestOptions{SnapshotID: tc.name, Kind: protocol.SnapshotKindPersistent, RawCheckpointDir: raw, FilesystemOnly: tc.layerOnly, BeforePublish: func(*protocol.SnapshotManifest, string) error {
						staged = true
						return nil
					}})
					if (err == nil) != tc.valid || staged != tc.valid {
						t.Fatalf("stage=%v err=%v", staged, err)
					}
					if !tc.valid {
						exists, err := m.CheckpointManifestExists(ctx, tc.name)
						if err != nil || exists {
							t.Fatalf("published incomplete capture: exists=%v err=%v", exists, err)
						}
						return
					}
					if !tc.layerOnly {
						path, _, _, err := m.PrepareRestoreView(ctx, mf, "empty-pages")
						if err != nil {
							t.Fatal(err)
						}
						for _, name := range []string{protocol.GVisorPagesMetaImg, protocol.GVisorPagesImg} {
							info, err := os.Stat(filepath.Join(path, name))
							if err != nil || info.Size() != 0 {
								t.Fatalf("empty %s missing from restore view: %v", name, err)
							}
						}
					}
				})
			}
		})
	}
}

func TestIncrementalCaptureRepairsReusedPages(t *testing.T) {
	for _, engine := range []string{"go", "rust"} {
		t.Run(engine, func(t *testing.T) {
			remote, err := storage.NewLocalFSBackend(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			root := t.TempDir()
			m, err := NewManager(ManagerConfig{L2CASDir: root, RemoteStore: remote, RustArenaHelper: captureEngine(t, engine)})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			raw := t.TempDir()
			good := []byte("live page")
			for _, name := range []string{protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.GVisorPagesImg} {
				if err := os.WriteFile(filepath.Join(raw, name), good, 0600); err != nil {
					t.Fatal(err)
				}
			}
			opts := IngestOptions{SnapshotID: "base", Kind: protocol.SnapshotKindPersistent, RawCheckpointDir: raw, ParentSnapshotID: "unavailable-parent", BootstrapToken: "guest-credential"}
			base, _, err := m.IngestRawCheckpoint(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			if base.ParentSnapshotID != opts.ParentSnapshotID || base.BootstrapToken != opts.BootstrapToken || base.ReusedChunkCount != 0 {
				t.Fatal("full capture lost its lineage or guest identity")
			}
			key := storage.ChunkKey(base.Chunks[0].Blake3Hash)
			bad := bytes.Repeat([]byte{'x'}, len(good))
			if err := remote.PutBlob(t.Context(), key, bytes.NewReader(bad), int64(len(bad))); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, key), bad, 0600); err != nil {
				t.Fatal(err)
			}
			opts.ParentSnapshotID, opts.SnapshotID = base.SnapshotID, "new"
			next, _, err := m.IngestRawCheckpoint(t.Context(), opts)
			if err != nil || next.ReusedChunkCount != 1 || next.DirtyChunkCount != 0 {
				t.Fatalf("invalid incremental capture: %v", err)
			}
			localPage, err := os.ReadFile(filepath.Join(root, key))
			if err != nil || !bytes.Equal(localPage, good) {
				t.Fatalf("invalid local page: %v", err)
			}
			remotePage, err := remote.GetBlob(t.Context(), key)
			if err != nil || !bytes.Equal(remotePage, good) {
				t.Fatalf("invalid remote page: %v", err)
			}
			path := filepath.Join(root, key)
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if err := unix.Mkfifo(path, 0600); err != nil {
				t.Fatal(err)
			}
			opts.SnapshotID = "pipe-repair"
			if _, _, err := m.IngestRawCheckpoint(t.Context(), opts); err != nil {
				t.Fatalf("replace non-regular page entry: %v", err)
			}
			if b, err := os.ReadFile(path); err != nil || !bytes.Equal(b, good) {
				t.Fatalf("invalid replacement page: %v", err)
			}
		})
	}
}

func TestIndependentCapturesKeepIdenticalStagedPages(t *testing.T) {
	for _, engine := range []string{"go", "rust"} {
		t.Run(engine, func(t *testing.T) {
			root, raw := t.TempDir(), t.TempDir()
			m, err := NewManager(ManagerConfig{L2CASDir: root, RustArenaHelper: captureEngine(t, engine)})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			for _, name := range []string{protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.GVisorPagesImg} {
				if err := os.WriteFile(filepath.Join(raw, name), []byte("guest"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			opts := IngestOptions{SnapshotID: "pending", Kind: protocol.SnapshotKindPersistent, RawCheckpointDir: raw}
			var staged *protocol.SnapshotManifest
			var uri string
			interrupted := errors.New("interrupted before publication")
			opts.BeforePublish = func(mf *protocol.SnapshotManifest, u string) error { staged, uri = mf, u; return interrupted }
			if _, _, err := m.IngestRawCheckpoint(t.Context(), opts); !errors.Is(err, interrupted) {
				t.Fatal(err)
			}
			path := filepath.Join(root, storage.ChunkKey(staged.Chunks[0].Blake3Hash))
			file, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			first, err := file.Stat()
			if err != nil {
				t.Fatal(err)
			}
			opts.SnapshotID, opts.BeforePublish = "independent", nil
			other, _, err := m.IngestRawCheckpoint(t.Context(), opts)
			if err != nil || other.DirtyChunkCount != 1 || other.ReusedChunkCount != 0 {
				t.Fatalf("unrelated capture: %v, %v", other, err)
			}
			now, err := os.Stat(path)
			if err != nil || !os.SameFile(first, now) {
				t.Fatalf("rewrote an identical staged object: %v", err)
			}
			if err := m.RecoverCheckpoint(t.Context(), staged, uri); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestIngestRejectsMislabeledHelperResult(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	helper := filepath.Join(dir, "helper")
	t.Setenv("CAPTURE_DRAFT", filepath.Join(dir, "draft.json"))
	t.Setenv("CAPTURE_ARGS", filepath.Join(dir, "args"))
	script := `#!/bin/sh
set -eu
printf '%s\n' "$@" > "$CAPTURE_ARGS"
shift
while [ "$#" -gt 1 ]; do
    if [ "$1" = --output-manifest ]; then cp "$CAPTURE_DRAFT" "$2"; exit; fi
    shift 2
done
exit 1
`
	if err := os.WriteFile(helper, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(ManagerConfig{NodeID: "worker", L2CASDir: t.TempDir(), RustArenaHelper: helper})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	fp := protocol.CompatibilityFingerprint{Architecture: "amd64", CPUProfileHash: "profile", RunscVersion: "source"}
	opts := IngestOptions{SnapshotID: "capture", Kind: protocol.SnapshotKindPersistent, RawCheckpointDir: t.TempDir(), Fingerprint: fp, BootstrapToken: "private-guest-credential",
		BeforePublish: func(*protocol.SnapshotManifest, string) error { t.Fatal("staged a mislabeled snapshot"); return nil }}
	mf := protocol.SnapshotManifest{SchemaVersion: 1, SnapshotID: opts.SnapshotID, Kind: opts.Kind, OriginNodeID: "worker", Fingerprint: fp, ChunkSize: protocol.DefaultChunkSize, IncludeMemory: true,
		CheckpointImgHash: fmt.Sprintf("%x", blake3.Sum256([]byte("a"))), CheckpointImgSize: 1, PagesMetaImgHash: fmt.Sprintf("%x", blake3.Sum256(nil))}
	for _, change := range []func(*protocol.SnapshotManifest){
		func(m *protocol.SnapshotManifest) { m.Fingerprint.RunscVersion = "other" },
		func(m *protocol.SnapshotManifest) { m.ParentSnapshotID = "other" },
		func(m *protocol.SnapshotManifest) { m.OriginNodeID = "other" },
	} {
		draft := mf
		change(&draft)
		data, err := json.Marshal(draft)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(os.Getenv("CAPTURE_DRAFT"), data, 0600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := m.IngestRawCheckpoint(ctx, opts); err == nil {
			t.Fatal("accepted incorrect provenance")
		}
	}
	// Even an accurately labeled draft must have the promised bytes on disk.
	data, err := json.Marshal(mf)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("CAPTURE_DRAFT"), data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.IngestRawCheckpoint(ctx, opts); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("draft without staged files: %v", err)
	}
	for name, body := range map[string][]byte{protocol.GVisorCheckpointImg: []byte("x"), protocol.GVisorPagesMetaImg: {}} {
		if err := writeAtomicFile(filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(mf.SnapshotID, name)), body); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := m.IngestRawCheckpoint(ctx, opts); !errors.Is(err, storage.ErrBlobIntegrity) {
		t.Fatalf("draft with damaged staged bytes: %v", err)
	}
	args, err := os.ReadFile(os.Getenv("CAPTURE_ARGS"))
	if err != nil || bytes.Contains(args, []byte(opts.BootstrapToken)) {
		t.Fatal("helper received guest credential or failed to run")
	}
}
