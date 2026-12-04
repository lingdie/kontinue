package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/internal/node/hydrator"
)

func serveArenaFS(ctx context.Context, socket string, cfg arena.ManagerConfig) error {
	if !filepath.IsAbs(socket) {
		return errors.New("ArenaFS requires an absolute private socket path")
	}
	syscall.Umask(0077)
	lock, err := hydrator.LockNodeState(filepath.Dir(socket))
	if err != nil {
		return fmt.Errorf("lock ArenaFS socket directory: %w", err)
	}
	defer lock.Close()
	if st, err := os.Lstat(socket); err == nil {
		if st.Mode()&os.ModeSocket == 0 {
			return errors.New("ArenaFS socket path occupied by another file")
		}
		if err := os.Remove(socket); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	m, err := arena.NewManager(cfg)
	if err != nil {
		return err
	}
	defer m.Shutdown()
	lis, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer lis.Close()
	srv := &http.Server{Handler: m.PageServerHandler(), ReadHeaderTimeout: 5 * time.Second}
	context.AfterFunc(ctx, func() { _ = srv.Close() })
	err = srv.Serve(lis)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
