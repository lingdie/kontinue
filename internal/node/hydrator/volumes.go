package hydrator

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// prepareVolume creates the backing directory where the runtime will bind it.
// ktd runs tenant commands as uid/gid 1000. Finish initialization on retry if
// the daemon stopped between mkdir and chown; preserve workload permissions.
func prepareVolume(root string, v protocol.VolumeMount) (string, error) {
	if !v.Valid() || !filepath.IsAbs(root) {
		return "", fmt.Errorf("invalid volume mount")
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return "", err
	}
	p := filepath.Join(root, v.VolumeID)
	err := os.Mkdir(p, 0o700)
	if err != nil && !errors.Is(err, os.ErrExist) {
		return "", err
	}
	dir, err := os.OpenFile(p, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	info, err := dir.Stat()
	if err != nil {
		return "", err
	}
	if info.Sys().(*syscall.Stat_t).Uid == 0 && info.Mode().Perm() == 0o700 {
		if err := dir.Chown(1000, 1000); err != nil {
			return "", err
		}
		updated, err := dir.Stat()
		if err != nil {
			return "", err
		}
		if updated.Sys().(*syscall.Stat_t).Uid != 1000 {
			return "", fmt.Errorf("volume root must support workload uid 1000")
		}
	}
	return p, nil
}
