// Package durablefs persists file data and directory entries on POSIX storage.
package durablefs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Sync works on both regular files and directories.
func Sync(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// SyncParents persists each directory from dir up to and including root.
// Another writer may have created a visible ancestor without syncing it yet.
func SyncParents(root, dir string) error {
	root, dir = filepath.Clean(root), filepath.Clean(dir)
	rel, err := filepath.Rel(root, dir)
	if err != nil || !filepath.IsLocal(rel) {
		return fmt.Errorf("directory %q is outside storage root %q", dir, root)
	}
	for {
		if err := Sync(dir); err != nil {
			return err
		}
		if dir == root {
			return nil
		}
		dir = filepath.Dir(dir)
	}
}

// MakeRoot persists a newly created storage root beneath its existing ancestor.
// Opening an existing root also works for read-only backup verification.
func MakeRoot(root string) error {
	root = filepath.Clean(root)
	dir := root
	for {
		info, err := os.Stat(dir)
		if err == nil {
			if !info.IsDir() {
				return fmt.Errorf("%s is not a directory", dir)
			}
			if dir == root {
				return nil
			}
			break
		}
		if !errors.Is(err, os.ErrNotExist) || dir == filepath.Dir(dir) {
			return err
		}
		dir = filepath.Dir(dir)
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return err
	}
	return SyncParents(dir, root)
}
