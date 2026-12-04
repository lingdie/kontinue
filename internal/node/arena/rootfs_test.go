package arena

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"lukechampine.com/blake3"
)

func TestStageFilesystemLayerChecksTheCompleteArtifact(t *testing.T) {
	ctx := context.Background()
	remote, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(ManagerConfig{L2CASDir: t.TempDir(), RemoteStore: remote})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Shutdown()
	data := []byte("filesystem checkpoint artifact")
	sum := blake3.Sum256(data)
	for _, tc := range []struct {
		name   string
		object []byte
		valid  bool
	}{
		{"complete", data, true}, {"truncated", data[:8], false}, {"extended", append(bytes.Clone(data), 0), false}, {"changed", bytes.Repeat([]byte("!"), len(data)), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mf := &protocol.SnapshotManifest{SnapshotID: tc.name, RootfsUpperTarHash: hex.EncodeToString(sum[:]), RootfsUpperTarSize: int64(len(data))}
			if _, err := remote.PutManifest(ctx, tc.name, mf); err != nil {
				t.Fatal(err)
			}
			if err := remote.PutBlob(ctx, storage.ArtifactKey(tc.name, protocol.RootfsUpperTar), bytes.NewReader(tc.object), int64(len(tc.object))); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(t.TempDir(), "rootfs")
			path, err := m.StageFilesystemLayer(ctx, tc.name, dir)
			if tc.valid {
				if err != nil {
					t.Fatal(err)
				}
				b, err := os.ReadFile(path)
				if err != nil || !bytes.Equal(b, data) {
					t.Fatalf("staged layer %q: %v", b, err)
				}
			} else {
				if err == nil {
					t.Fatal("accepted an artifact different from its manifest")
				}
				if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("partial artifact persisted: %v", err)
				}
			}
		})
	}
}
