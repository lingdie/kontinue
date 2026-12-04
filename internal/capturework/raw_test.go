package capturework

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestSurvivingCheckpointHelperFencesReapingAndRetry(t *testing.T) {
	scratch := t.TempDir()
	raw, err := Begin(t.Context(), scratch, "snapshot")
	if err != nil {
		t.Fatal(err)
	}
	input := filepath.Join(raw.Path(), "pages.img")
	if err := os.WriteFile(input, []byte("checkpoint"), 0600); err != nil {
		t.Fatal(err)
	}
	other, err := Begin(t.Context(), scratch, "another")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	cmd := exec.CommandContext(t.Context(), "sh", "-c", "read -r done")
	Inherit(raw.Context(t.Context()), cmd)
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()

	// Drop all of the worker's ownership while the exec child still runs.
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Begin(t.Context(), scratch, "snapshot"); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("competing producer: %v", err)
	}
	if err := Reap(t.Context(), scratch); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(input); err != nil || string(b) != "checkpoint" {
		t.Fatalf("lost a live input: %q, %v", b, err)
	}
	if _, err := in.Write([]byte("done\n")); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := Reap(t.Context(), scratch); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Dir(raw.Path())); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("abandoned workspace survived: %v", err)
	}
	if _, err := os.Stat(other.Path()); err != nil {
		t.Fatalf("lost the other live capture: %v", err)
	}
	retry, err := Begin(t.Context(), scratch, "snapshot")
	if err != nil {
		t.Fatal(err)
	}
	defer retry.Close()
	if entries, err := os.ReadDir(retry.Path()); err != nil || len(entries) != 0 {
		t.Fatalf("retry inherited input: %v, %v", entries, err)
	}
}
