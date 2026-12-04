package hydrator

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestVerifiedVolumeRootAndPinnedPreparation(t *testing.T) {
	base := t.TempDir()
	path := filepath.Join(base, "share")
	store, err := NewVolumeStore(path, "site-a", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Check(); err == nil {
		t.Fatal("accepted missing filesystem")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing root was created: %v", err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(path, volumeStoreMarker)
	for _, value := range []string{"", "site-b", "site-a\n\n", "site-a\nextra"} {
		if err := os.WriteFile(marker, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		if err := store.Check(); err == nil {
			t.Fatalf("accepted invalid marker %q", value)
		}
	}
	if err := os.Rename(marker, marker+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(marker+".old", []byte("site-a"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(marker+".old", marker); err != nil {
		t.Fatal(err)
	}
	if err := store.Check(); err == nil {
		t.Fatal("accepted symlink marker")
	}
	if err := os.Rename(marker+".old", marker); err != nil {
		t.Fatal(err)
	}
	store.hostRoot = base
	if err := store.Check(); err == nil {
		t.Fatal("accepted a different host directory")
	}
	store.hostRoot = path
	root, err := store.openRoot()
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	original := path + "-original"
	if err := os.Rename(path, original); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := store.Check(); err == nil {
		t.Fatal("accepted an unmarked replacement")
	}
	v := protocol.VolumeMount{VolumeID: "data-fixture", MountPath: "/data"}
	dir, err := openVolumeDirectory(root, v)
	if err != nil {
		t.Fatal(err)
	}
	dir.Close()
	if _, err := os.Stat(filepath.Join(original, v.VolumeID)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(path, v.VolumeID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("wrote to replacement filesystem: %v", err)
	}
}
