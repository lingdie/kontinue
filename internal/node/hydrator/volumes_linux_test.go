package hydrator

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestPinnedVolumeMountNamespace(t *testing.T) {
	if os.Getenv("KONTINUE_TEST_VOLUME_MOUNTS") != "1" {
		t.Skip("set KONTINUE_TEST_VOLUME_MOUNTS=1 on a Linux host with CAP_SYS_ADMIN")
	}
	base := t.TempDir()
	source, aliases := filepath.Join(base, "source"), filepath.Join(base, "aliases")
	for _, dir := range []string{source, aliases} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(source, "proof"), []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	pinned, err := os.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Close()
	alias := filepath.Join(aliases, "0")
	fd := fmt.Sprintf("/proc/%d/fd/%d", os.Getpid(), pinned.Fd())
	run := func(command ...string) ([]byte, error) {
		args := []string{"--mount", "--propagation", "private", "--", "sh", "-ec", mountPinnedVolumes, "sh", aliases, source, fd, alias, "--"}
		return exec.CommandContext(t.Context(), "unshare", append(args, command...)...).CombinedOutput()
	}
	if out, err := run("cat", filepath.Join(alias, "proof")); err != nil || string(out) != "original" {
		t.Fatalf("read verified volume: %q, %v", out, err)
	}
	if err := os.Rename(source, source+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	out, err := run("touch", filepath.Join(alias, "wrong-guest"))
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 75 {
		t.Fatalf("replacement directory passed mount check: %q, %v", out, err)
	}
	for _, dir := range []string{source, aliases} {
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 0 {
			t.Fatalf("unexpected files outside private mount namespace: %v, %v", entries, err)
		}
	}
}
