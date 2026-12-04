package arena

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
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
			path, err := m.StageFilesystemLayer(ctx, mf, dir)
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

func TestFilesystemRestoreRepairsDamagedLocalLayer(t *testing.T) {
	remote, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(ManagerConfig{L2CASDir: t.TempDir(), RemoteStore: remote})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	body := []byte("published layer")
	sum := blake3.Sum256(body)
	mf := &protocol.SnapshotManifest{SnapshotID: "verified", RootfsUpperTarHash: hex.EncodeToString(sum[:]), RootfsUpperTarSize: int64(len(body))}
	key := storage.ArtifactKey(mf.SnapshotID, protocol.RootfsUpperTar)
	local := filepath.Join(m.cfg.L2CASDir, key)
	put := func(b []byte) {
		t.Helper()
		if err := remote.PutBlob(t.Context(), key, bytes.NewReader(b), int64(len(b))); err != nil {
			t.Fatal(err)
		}
	}
	dir := filepath.Join(t.TempDir(), "restore")
	bad := append(bytes.Clone(body), 'x')
	if err := writeAtomicFile(local, bad); err != nil {
		t.Fatal(err)
	}
	put(body[:2])
	if _, err := m.StageFilesystemLayer(t.Context(), mf, dir); !errors.Is(err, storage.ErrBlobIntegrity) {
		t.Fatalf("accepted two invalid copies: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial layer survived: %v", err)
	}
	put(body)
	path, err := m.StageFilesystemLayer(t.Context(), mf, dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{local, path} {
		if b, err := os.ReadFile(p); err != nil || !bytes.Equal(b, body) {
			t.Fatalf("%s differs from published layer: %v", p, err)
		}
	}
	if err := remote.DeleteBlob(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if _, err := m.StageFilesystemLayer(t.Context(), mf, filepath.Join(t.TempDir(), "offline")); err != nil {
		t.Fatal(err)
	}
}

// Run in a memory-limited Linux container with the Rust helper installed under
// bin/. Both capture engines must publish and restore a layer larger than RAM.
func TestLargeFilesystemCheckpointUnderMemoryLimit(t *testing.T) {
	if os.Getenv("KONTINUE_TEST_LARGE_LAYER") != "1" {
		t.Skip("set KONTINUE_TEST_LARGE_LAYER=1 in a 96 MiB container")
	}
	raw := t.TempDir()
	src, err := os.Create(filepath.Join(raw, protocol.RootfsUpperTar))
	if err != nil {
		t.Fatal(err)
	}
	hash := blake3.New(32, nil)
	writer := tar.NewWriter(io.MultiWriter(src, hash))
	const size = 160 << 20
	if err := writer.WriteHeader(&tar.Header{Name: "large.bin", Mode: 0600, Size: size}); err != nil {
		t.Fatal(err)
	}
	block := bytes.Repeat([]byte("0123"), 16384)
	for i := 0; i < size; i += len(block) {
		if _, err := writer.Write(block); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(writer.Close(), src.Close()); err != nil {
		t.Fatal(err)
	}
	for _, engine := range []string{"go", "rust"} {
		t.Run(engine, func(t *testing.T) {
			remote, err := storage.NewLocalFSBackend(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			m, err := NewManager(ManagerConfig{L2CASDir: t.TempDir(), RemoteStore: remote, RustArenaHelper: captureEngine(t, engine)})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			mf, _, err := m.IngestRawCheckpoint(t.Context(), IngestOptions{RawCheckpointDir: raw, SnapshotID: engine, Kind: protocol.SnapshotKindPersistent, FilesystemOnly: true})
			if err != nil || mf.RootfsUpperTarHash != hex.EncodeToString(hash.Sum(nil)) || mf.RootfsUpperTarSize <= size {
				t.Fatalf("capture digest or size: %v", err)
			}
			key := storage.ArtifactKey(engine, protocol.RootfsUpperTar)
			if err := os.Remove(filepath.Join(m.cfg.L2CASDir, key)); err != nil {
				t.Fatal(err)
			}
			path, err := m.StageFilesystemLayer(t.Context(), mf, filepath.Join(t.TempDir(), "verified"))
			if err != nil {
				t.Fatal(err)
			}
			if err := verifyLocalCheckpointBlob(path, checkpointBlob{key: key, hash: mf.RootfsUpperTarHash, size: mf.RootfsUpperTarSize}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
