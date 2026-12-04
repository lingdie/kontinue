// Package capturework owns the disposable input images written by runsc.
// A staged checkpoint receipt references only independently synced CAS objects.
package capturework

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/kontinue-sh/kontinue/internal/durablefs"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"golang.org/x/sys/unix"
)

type Raw struct {
	lease *os.File
}

type leaseKey struct{}

// Begin fences concurrent producers of the same snapshot, including a helper
// that outlived its worker. The root lock serializes directory creation/removal.
func Begin(ctx context.Context, scratch, id string) (*Raw, error) {
	if !protocol.ValidSnapshotID(id) {
		return nil, errors.New("invalid raw checkpoint ID")
	}
	root := filepath.Join(scratch, "raw-captures")
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	parent, err := durablefs.LockDirectory(ctx, root)
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	dir := filepath.Join(root, fmt.Sprintf("%x", sha256.Sum256([]byte(id))))
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	f, err := tryLease(dir)
	if err != nil {
		return nil, fmt.Errorf("claim raw checkpoint %s: %w", id, err)
	}
	raw := &Raw{lease: f}
	// A stopped producer may have left an incomplete image from this ID.
	if err := raw.DiscardInput(); err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := os.Mkdir(raw.Path(), 0700); err != nil {
		_ = f.Close()
		return nil, err
	}
	return raw, nil
}

func tryLease(dir string) (*os.File, error) {
	f, err := os.OpenFile(dir, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func (r *Raw) Path() string { return filepath.Join(r.lease.Name(), "input") }

func (r *Raw) Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, leaseKey{}, r.lease)
}

// Inherit keeps the same open file description locked through exec and worker
// exit. Only the checkpoint driver and chunker receive this descriptor.
func Inherit(ctx context.Context, cmd *exec.Cmd) {
	if lease, ok := ctx.Value(leaseKey{}).(*os.File); ok {
		cmd.ExtraFiles = append(cmd.ExtraFiles, lease)
	}
}

func (r *Raw) DiscardInput() error { return os.RemoveAll(r.Path()) }

func (r *Raw) Close() error {
	dir := r.lease.Name()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	parent, err := durablefs.LockDirectory(ctx, filepath.Dir(dir))
	if err != nil {
		return errors.Join(err, r.lease.Close())
	}
	defer parent.Close()
	// Children may still have the inherited descriptor after cancellation.
	if err := r.lease.Close(); err != nil {
		return err
	}
	return removeIdle(dir)
}

func removeIdle(dir string) error {
	f, err := tryLease(dir)
	if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	return os.RemoveAll(dir)
}

// Reap removes abandoned capture directories on startup and periodic sweeps.
func Reap(ctx context.Context, scratch string) error {
	root := filepath.Join(scratch, "raw-captures")
	parent, err := durablefs.LockDirectory(ctx, root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer parent.Close()
	for {
		items, err := parent.ReadDir(64)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		for _, item := range items {
			if err := ctx.Err(); err != nil {
				return err
			}
			if item.IsDir() && protocol.ValidChunkHash(item.Name()) {
				if err := removeIdle(filepath.Join(root, item.Name())); err != nil {
					return err
				}
			}
		}
	}
}
