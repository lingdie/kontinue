package hydrator

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRunscVersionUsesDriverNamespace(t *testing.T) {
	dir := t.TempDir()
	write := func(name, script string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+script), 0700); err != nil {
			t.Fatal(err)
		}
	}
	write("nsenter", `[ "$*" = "-t 1 -m -- /host/wrapper --version" ] || exit 17
echo 'runsc version host-release'
echo 'spec: 1.2.1'`)
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	d := &GVisorSandboxDriver{cfg: GVisorDriverConfig{UseHostNsenter: true, RunscWrapperBin: "/host/wrapper"}}
	if got, err := d.RunscVersion(t.Context()); err != nil || got != "runsc version host-release" {
		t.Fatalf("host version: %q, %v", got, err)
	}
	d.cfg.UseHostNsenter = false
	d.cfg.RunscWrapperBin = filepath.Join(dir, "wrapper")
	for _, tc := range []struct{ script, want string }{
		{"exit 1", ""}, {"echo 'spec: 1.2.1'", ""}, {"echo 'runsc version '", ""},
		{"echo 'runsc version local-release'", "runsc version local-release"},
	} {
		write("wrapper", tc.script)
		if got, err := d.RunscVersion(t.Context()); got != tc.want || (err != nil) != (tc.want == "") {
			t.Fatalf("local wrapper %q: %q, %v", tc.script, got, err)
		}
	}
}
