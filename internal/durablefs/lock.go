package durablefs

import (
	"context"
	"errors"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

// LockDirectory takes an exclusive, cancellable flock on an existing directory.
func LockDirectory(ctx context.Context, root string) (*os.File, error) {
	dir, err := os.Open(root)
	if err != nil {
		return nil, err
	}
	var retry *time.Ticker
	for {
		if err = ctx.Err(); err != nil {
			break
		}
		err = unix.Flock(int(dir.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return dir, nil
		}
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if !errors.Is(err, unix.EWOULDBLOCK) {
			break
		}
		if retry == nil {
			retry = time.NewTicker(25 * time.Millisecond)
			defer retry.Stop()
		}
		select {
		case <-retry.C:
		case <-ctx.Done():
		}
	}
	_ = dir.Close()
	return nil, err
}
