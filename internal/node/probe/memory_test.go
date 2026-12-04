package probe

import (
	"os"
	"path/filepath"
	"testing"
)

func TestNodeMemoryReadsAvailableAndValidatesUnits(t *testing.T) {
	for _, tc := range []struct {
		name, contents string
		available      int64
	}{
		{"healthy", "MemTotal: 2000 kB\nMemFree: 8 kB\nMemAvailable: 1234 kB\n", 1234 * 1024},
		{"under pressure", "MemAvailable: 0 kB\nMemTotal: 2000 kB\n", 0},
		{"missing available", "MemTotal: 2000 kB\nMemFree: 123 kB\n", -1},
		{"wrong units", "MemTotal: 2000 kB\nMemAvailable: 10 MB\n", -1},
		{"inconsistent", "MemTotal: 2000 kB\nMemAvailable: 2001 kB\n", -1},
		{"overflow", "MemTotal: 9223372036854775807 kB\nMemAvailable: 0 kB\n", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "meminfo")
			if err := os.WriteFile(path, []byte(tc.contents), 0600); err != nil {
				t.Fatal(err)
			}
			stats, err := ReadMemoryStats(path)
			if tc.available < 0 {
				if err == nil || stats != (MemoryStats{}) {
					t.Fatalf("accepted an invalid sample: %+v", stats)
				}
			} else if err != nil || stats.TotalBytes != 2000*1024 || stats.AvailableBytes != tc.available {
				t.Fatalf("unexpected sample %+v: %v", stats, err)
			}
		})
	}
}
