package hydrator

import (
	"archive/tar"
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestApplyRootfsLayerInPrivateRoot(t *testing.T) {
	if os.Getenv("KONTINUE_TEST_PRIVILEGED_ROOTFS") == "" {
		t.Skip("set KONTINUE_TEST_PRIVILEGED_ROOTFS in a privileged Linux worker")
	}
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "removed"), []byte("base"), 0644); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "upper.tar")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	archive := tar.NewWriter(file)
	for _, entry := range []struct{ name, body string }{{".wh.removed", ""}, {"restored", "payload"}} {
		if err := archive.WriteHeader(&tar.Header{Name: entry.name, Mode: 0640, Uid: 1000, Gid: 1000, Size: int64(len(entry.body))}); err != nil {
			t.Fatal(err)
		}
		if _, err := archive.Write([]byte(entry.body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := applyRootfsLayer(context.Background(), root, path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(root, "removed")); !os.IsNotExist(err) {
		t.Fatalf("whiteout: %v", err)
	}
	body, err := os.ReadFile(filepath.Join(root, "restored"))
	if err != nil || string(body) != "payload" {
		t.Fatalf("restored data %q: %v", body, err)
	}
}
