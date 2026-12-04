package store

import (
	"context"
	"crypto/rand"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestConcurrentPostgresVolumeStoreBinding(t *testing.T) {
	dsn := os.Getenv("KONTINUE_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("set KONTINUE_TEST_POSTGRES to a disposable database")
	}
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	schema := "volume_store_" + strings.ToLower(rand.Text())
	name := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db := &PostgresMetadataStore{pool: pool}
	if err := db.MigrateVolumeStore(ctx, ""); err != nil {
		t.Fatal(err)
	}

	type result struct {
		id  string
		err error
	}
	out := make(chan result, 2)
	for _, id := range []string{"alpha", "beta"} {
		go func() { out <- result{id, db.MigrateVolumeStore(ctx, id)} }()
	}
	a, b := <-out, <-out
	if (a.err == nil) == (b.err == nil) {
		t.Fatalf("conflicting store bindings: %v, %v", a.err, b.err)
	}
	if a.err != nil {
		a, b = b, a
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.MigrateVolumeStore(ctx, a.id); err != nil {
		t.Fatalf("cannot reopen bound store: %v", err)
	}
	for _, id := range []string{b.id, ""} {
		if err := db.MigrateVolumeStore(ctx, id); err == nil {
			t.Fatalf("replaced existing binding with %q", id)
		}
	}
}
