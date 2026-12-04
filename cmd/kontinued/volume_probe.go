package main

import (
	"context"
	"log"
	"sync/atomic"
	"time"
)

// A hard-mounted filesystem can block in the kernel. Keep one probe in flight
// and expire its last success independently of node heartbeats and HTTP probes.
type volumeStoreProbe struct {
	lastSuccess atomic.Pointer[time.Time]
}

func (p *volumeStoreProbe) ready() bool {
	last := p.lastSuccess.Load()
	return last != nil && time.Since(*last) < 15*time.Second
}

func (p *volumeStoreProbe) run(ctx context.Context, check func() error) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	failed := false
	for {
		start := time.Now()
		if err := check(); err != nil {
			p.lastSuccess.Store(nil)
			if !failed {
				log.Printf("shared volume store unavailable: %v", err)
			}
			failed = true
		} else {
			p.lastSuccess.Store(&start)
			if failed {
				log.Print("shared volume store recovered")
			}
			failed = false
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
