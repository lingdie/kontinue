package storage_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/kontinue-sh/kontinue/pkg/storage"
)

func TestLocalPublicationPreservesPreviousGenerationOnFailure(t *testing.T) {
	root := filepath.Join(t.TempDir(), "new", "bucket")
	b, err := storage.NewLocalFSBackend(root)
	if err != nil {
		t.Fatal(err)
	}
	key := "snapshots/live/state"
	ctx := t.Context()
	if err := b.PutBlob(ctx, key, strings.NewReader("previous"), 8); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		body io.Reader
		size int64
	}{
		{"short", ctx, strings.NewReader("bad"), 5},
		{"long", ctx, strings.NewReader("bad"), 2},
		{"declared-empty", ctx, strings.NewReader("bad"), 0},
		{"source-error", ctx, io.MultiReader(strings.NewReader("bad"), iotest.ErrReader(io.ErrClosedPipe)), 3},
		{"canceled", canceled, strings.NewReader("bad"), 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := b.PutBlob(tc.ctx, key, tc.body, tc.size); err == nil {
				t.Fatal("published incomplete input")
			}
			got, err := b.GetBlob(ctx, key)
			if err != nil || string(got) != "previous" {
				t.Fatalf("previous bytes %q, error %v", got, err)
			}
			files, err := os.ReadDir(filepath.Join(root, "snapshots", "live"))
			if err != nil || len(files) != 1 {
				t.Fatalf("staging files remained: %v, %v", files, err)
			}
		})
	}
	for _, body := range []string{"", "replacement"} {
		if err := b.PutBlob(ctx, key, strings.NewReader(body), -1); err != nil {
			t.Fatal(err)
		}
		got, err := b.GetBlob(ctx, key)
		if err != nil || string(got) != body {
			t.Fatalf("retry read %q: %v", got, err)
		}
	}
	if err := b.DeleteBlob(canceled, key); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled delete: %v", err)
	}
	if err := b.DeleteBlob(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err := b.DeleteBlob(ctx, key); err != nil {
		t.Fatalf("retry delete: %v", err)
	}
	if err := b.DeleteBlob(ctx, "missing/prefix/object"); err != nil {
		t.Fatal(err)
	}
}

func TestLocalPublicationKeepsReadersOnOneGeneration(t *testing.T) {
	b, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	const key = "snapshots/example/object"
	if err := b.PutBlob(ctx, key, strings.NewReader("old"), 3); err != nil {
		t.Fatal(err)
	}
	old, err := b.OpenBlob(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() { defer reader.Close(); done <- b.PutBlob(ctx, key, reader, 6) }()
	defer writer.Close()
	if _, err := writer.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	got, err := b.GetBlob(ctx, key)
	if err != nil || string(got) != "old" {
		t.Fatalf("visible during upload: %q, %v", got, err)
	}
	if _, err := writer.Write([]byte("est")); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(old); err != nil || !bytes.Equal(got, []byte("old")) {
		t.Fatalf("open reader changed generation: %q, %v", got, err)
	}
	if got, err := b.GetBlob(ctx, key); err != nil || string(got) != "newest" {
		t.Fatalf("new generation: %q, %v", got, err)
	}
}
