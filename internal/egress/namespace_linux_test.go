package egress

import (
	"os"
	"strings"
	"testing"
)

func TestInstallRefusesWorkerNamespace(t *testing.T) {
	for _, path := range []string{"/proc/1/ns/net", "/proc/self/ns/net"} {
		if ns, err := Install(t.Context(), path, "192.0.2.1", "invalid", false); err == nil || ns != nil || !strings.Contains(err.Error(), "worker network namespace") {
			t.Fatalf("expected worker namespace refusal, got %v", err)
		}
	}
	ns, err := os.CreateTemp(t.TempDir(), "ordinary-file")
	if err != nil {
		t.Fatal(err)
	}
	ns.Close()
	if pin, err := Install(t.Context(), ns.Name(), "192.0.2.1", "invalid", false); pin != nil || err == nil {
		t.Fatal("accepted non-namespace descriptor")
	}
}
