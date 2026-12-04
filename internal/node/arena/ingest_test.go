package arena

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

func TestIngestRequiresArtifactsForRequestedRestoreMode(t *testing.T) {
	for _, engine := range []string{"go", "rust"} {
		t.Run(engine, func(t *testing.T) {
			var helper string
			if engine == "rust" {
				helper = filepath.Join("..", "..", "..", "bin", "kontinue-arena-helper")
				if _, err := os.Stat(helper); errors.Is(err, os.ErrNotExist) {
					t.Skip("build the Rust helper with make build-rust")
				} else if err != nil {
					t.Fatal(err)
				}
			}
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
