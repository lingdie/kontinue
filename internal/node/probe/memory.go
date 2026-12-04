package probe

import (
	"bufio"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
)

type MemoryStats struct {
	TotalBytes     int64
	AvailableBytes int64
}

// ReadMemoryStats reads the kernel's estimate of memory available to workloads,
// including reclaimable cache. Linux reports kB in units of 1024 bytes.
func ReadMemoryStats(path string) (MemoryStats, error) {
	f, err := os.Open(path)
	if err != nil {
		return MemoryStats{}, err
	}
	defer f.Close()
	var stats MemoryStats
	stats.AvailableBytes = -1
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		key, value, _ := strings.Cut(scanner.Text(), ":")
		if key != "MemTotal" && key != "MemAvailable" {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) != 2 || fields[1] != "kB" {
			return MemoryStats{}, fmt.Errorf("invalid %s in meminfo", key)
		}
		kb, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || kb < 0 || kb > math.MaxInt64/1024 {
			return MemoryStats{}, fmt.Errorf("invalid %s value in meminfo", key)
		}
		if key == "MemTotal" {
			stats.TotalBytes = kb * 1024
		} else {
			stats.AvailableBytes = kb * 1024
		}
	}
	if err := scanner.Err(); err != nil {
		return MemoryStats{}, err
	}
	if stats.TotalBytes <= 0 || stats.AvailableBytes < 0 || stats.AvailableBytes > stats.TotalBytes {
		return MemoryStats{}, errors.New("incomplete or inconsistent node memory statistics")
	}
	return stats, nil
}
