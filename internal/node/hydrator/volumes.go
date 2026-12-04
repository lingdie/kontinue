package hydrator

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"golang.org/x/sys/unix"
)

// Bind the host path inside a private namespace, then compare the mounted
// directory with the still-open verified descriptor before starting gVisor.
const mountPinnedVolumes = `
mount -t tmpfs -o nosuid,nodev,noexec,mode=0700 tmpfs "$1" || exit 75
shift
while [ "$1" != "--" ]; do
	mkdir "$3" || exit 75
	mount --rbind "$1" "$3" || exit 75
	if ! [ "$3" -ef "$2" ]; then
		echo "host volume changed during runtime mount" >&2
		exit 75
	fi
	shift 3
done
shift
exec "$@"
`

var errVolumeMountUnavailable = errors.New("verified shared volume mount unavailable")

const volumeStoreMarker = ".kontinue-volume-store"

// VolumeStore identifies an operator-provisioned filesystem. The marker stays
// outside guest mounts and travels with the volume directories in backups.
type VolumeStore struct {
	root, id string
	hostRoot string
}

func NewVolumeStore(root, id string, hostMount bool) (*VolumeStore, error) {
	if !filepath.IsAbs(root) || !protocol.ValidVolumeStoreID(id) {
		return nil, errors.New("volume store requires an absolute root and a DNS label identifier")
	}
	s := &VolumeStore{root: root, id: id}
	if hostMount {
		s.hostRoot = filepath.Join("/proc/1/root", root)
	}
	return s, nil
}

func (s *VolumeStore) openRoot() (*os.File, error) {
	root, err := os.OpenFile(s.root, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("open shared volume root: %w", err)
	}
	if err := s.verifyRoot(root); err != nil {
		root.Close()
		return nil, err
	}
	return root, nil
}

func (s *VolumeStore) verifyRoot(root *os.File) error {
	fd, err := unix.Openat(int(root.Fd()), volumeStoreMarker, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open shared volume store marker: %w", err)
	}
	marker := os.NewFile(uintptr(fd), volumeStoreMarker)
	defer marker.Close()
	st, err := marker.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() {
		return errors.New("shared volume store marker must be a regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(marker, int64(len(s.id)+2)))
	if err != nil {
		return err
	}
	if strings.TrimSuffix(string(raw), "\n") != s.id {
		return errors.New("shared volume store identifier mismatch")
	}
	if s.hostRoot != "" {
		local, err := root.Stat()
		if err != nil {
			return err
		}
		host, err := os.Stat(s.hostRoot)
		if err != nil || !os.SameFile(local, host) {
			return errors.New("shared volume root differs between daemon and host runtime")
		}
	}
	return nil
}

func (s *VolumeStore) Check() error {
	root, err := s.openRoot()
	if err != nil {
		return err
	}
	return root.Close()
}

// ktd runs tenant commands as uid/gid 1000. Finish initialization on retry if
// the daemon stopped between mkdir and chown; preserve workload permissions.
func openVolumeDirectory(root *os.File, v protocol.VolumeMount) (*os.File, error) {
	if !v.Valid() {
		return nil, errors.New("invalid volume mount")
	}
	parent := int(root.Fd())
	if err := unix.Mkdirat(parent, v.VolumeID, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	fd, err := unix.Openat(parent, v.VolumeID, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	dir := os.NewFile(uintptr(fd), filepath.Join(root.Name(), v.VolumeID))
	if err := setVolumeOwner(dir); err != nil {
		dir.Close()
		return nil, err
	}
	return dir, nil
}

func setVolumeOwner(dir *os.File) error {
	info, err := dir.Stat()
	if err != nil {
		return err
	}
	if info.Sys().(*syscall.Stat_t).Uid == 0 && info.Mode().Perm() == 0o700 {
		if err := dir.Chown(1000, 1000); err != nil {
			return err
		}
		updated, err := dir.Stat()
		if err != nil {
			return err
		}
		if updated.Sys().(*syscall.Stat_t).Uid != 1000 {
			return errors.New("volume root must support workload uid 1000")
		}
	}
	return nil
}

// Local development and the CRI driver use conventional bind sources.
func prepareVolume(path string, v protocol.VolumeMount) (string, error) {
	if !v.Valid() || !filepath.IsAbs(path) {
		return "", errors.New("invalid volume mount")
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return "", err
	}
	root, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer root.Close()
	dir, err := openVolumeDirectory(root, v)
	if err != nil {
		return "", err
	}
	return dir.Name(), dir.Close()
}
