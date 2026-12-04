package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/kontinue-sh/kontinue/internal/recovery"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

func runVerifySnapshots(args []string) error {
	fs := flag.NewFlagSet("verify-snapshots", flag.ContinueOnError)
	parallel := fs.Int("concurrency", 4, "maximum concurrent checkpoint object reads")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *parallel < 1 {
		return errors.New("verify-snapshots expects a positive --concurrency and no positional arguments")
	}
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		return errors.New("POSTGRES_DSN must identify the metadata database to verify")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	endpoint, local := os.Getenv("CAS_HTTP_URL"), os.Getenv("LOCAL_CAS_ROOT")
	if endpoint == "" {
		if local == "" {
			return errors.New("set CAS_HTTP_URL or LOCAL_CAS_ROOT to the storage to verify")
		}
		info, err := os.Stat(local)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return errors.New("LOCAL_CAS_ROOT must be an existing directory")
		}
	}
	cas, err := storage.OpenBackend(ctx, endpoint, local)
	if err != nil {
		return err
	}
	meta, err := store.NewPostgresMetadataStore(ctx, dsn)
	if err != nil {
		return errors.New("invalid PostgreSQL configuration for snapshot verification")
	}
	defer meta.Close()
	result, err := recovery.VerifySnapshots(ctx, meta, cas, *parallel)
	if err != nil {
		return err
	}
	fmt.Printf("Verified %d snapshot manifests, %d distinct objects and %d bytes\n", result.Snapshots, result.Objects, result.Bytes)
	return nil
}
