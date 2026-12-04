package arena

import (
	"archive/tar"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestCheckpointDescriptorIsCompleteAndReplayable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoint.tar")
	mf := &protocol.SnapshotManifest{SnapshotID: "snapshot", CreatedAt: time.Unix(1, 0).UTC()}
	write := func() error { return writeKubeletCheckpointTar(path, mf, "remote", "/cache/manifest") }
	read := func() []byte {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if err := write(); err != nil {
		t.Fatal(err)
	}
	first := read()
	tr := tar.NewReader(bytes.NewReader(first))
	for _, name := range []string{"kontinue-descriptor.json", protocol.ManifestFileName} {
		entry, err := tr.Next()
		if err != nil || entry.Name != name || entry.Size == 0 {
			t.Fatalf("missing tar entry %s: %v", name, err)
		}
		if !entry.ModTime.Equal(mf.CreatedAt) {
			t.Fatalf("entry timestamp differs from snapshot: %v", entry.ModTime)
		}
	}
	if _, err := tr.Next(); err != io.EOF || !bytes.Equal(first[len(first)-1024:], make([]byte, 1024)) {
		t.Fatal("missing tar trailer")
	}
	if err := write(); err != nil || !bytes.Equal(read(), first) {
		t.Fatalf("replay changed the descriptor: %v", err)
	}
	mf.CreatedAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := write(); err == nil || !bytes.Equal(read(), first) {
		t.Fatalf("failed encoding replaced the kubelet descriptor: %v", err)
	}
}
