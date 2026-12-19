package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/internal/node/hydrator"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

const arenaRoot = "/var/lib/kontinue-arena"
const budgetInterval = 15 * time.Second

// One sampler owns the slow walk and optional remote I/O. Heartbeats, lease
// recovery and active sandboxes must not wait for storage to respond.
type arenaMonitor struct {
	manager       *arena.Manager
	service       *hydrator.Service
	cursor        arena.RetentionCursor
	after         string // owned by the single sampler
	limits        arena.Budget
	root          string
	backend       storage.Backend
	admittedUntil atomic.Pointer[time.Time]
}

func (m *arenaMonitor) pressure() bool {
	if !m.limits.Enabled() {
		return false
	}
	until := m.admittedUntil.Load()
	return until == nil || !time.Now().Before(*until)
}

func (m *arenaMonitor) sample(ctx context.Context) (report *arena.Usage, removed int, err error) {
	defer func() {
		if err != nil || report.OverBudget {
			m.admittedUntil.Store(nil)
			return
		}
		m.after = ""
		until := time.Now().Add(3 * budgetInterval)
		m.admittedUntil.Store(&until)
	}()
	report, batch, err := m.limits.InspectRetention(ctx, m.root, m.after, &m.cursor)
	// A disappearing restore view is expected while the worker releases it.
	if errors.Is(err, os.ErrNotExist) {
		report, batch, err = m.limits.InspectRetention(ctx, m.root, m.after, &m.cursor)
	}
	if err == nil && m.service != nil && batch != nil {
		if report.OverBudget {
			m.admittedUntil.Store(nil)
		}
		var gcErr error
		removed, gcErr = m.service.ReclaimRetired(ctx, batch)
		if gcErr != nil {
			slog.Warn("retired Arena files retained after incomplete check", "removed_entries", removed)
		}
		if removed > 0 {
			report, err = m.limits.Inspect(ctx, m.root, m.after)
			return
		}
	}
	if err != nil || !report.OverBudget {
		return
	}
	m.admittedUntil.Store(nil)
	m.after = report.NextPage()
	removed, err = m.limits.ReclaimDownloads(ctx, m.root, m.backend, report)
	// Download eviction is cheaper. A missing download must not starve
	// captured chunks whose publication or retirement can be established.
	if removed == 0 && m.manager != nil && (report.CaptureCandidates.Inodes > 0 || report.EmptyCaptureShards > 0) && (err == nil || errors.Is(err, storage.ErrObjectNotFound) || errors.Is(err, storage.ErrBlobIntegrity)) {
		removed, err = m.manager.ReclaimCaptured(ctx, m.limits, m.root)
	}
	if err == nil && removed > 0 {
		report, err = m.limits.Inspect(ctx, m.root, m.after)
	}
	return
}

func (m *arenaMonitor) run(ctx context.Context) {
	if !m.limits.Enabled() {
		return
	}
	ticker := time.NewTicker(budgetInterval)
	defer ticker.Stop()
	var previous bool
	for {
		scan, cancel := context.WithTimeout(ctx, budgetInterval)
		report, removed, err := m.sample(scan)
		cancel()
		blocked := m.pressure()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			// Storage errors can include signed URLs. Keep the cause private.
			slog.Warn("arena budget check failed, new placements paused", "removed_entries", removed)
		} else if previous != blocked || removed > 0 {
			slog.Info("arena budget check", "pressure", blocked, "allocated_bytes", report.Total.Allocated,
				"inodes", report.Total.Inodes, "removed_entries", removed)
		}
		previous = blocked
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
