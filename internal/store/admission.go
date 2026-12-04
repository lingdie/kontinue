package store

import (
	"context"
	"time"
)

// TrackAdmission keeps an admitted request visible to suspend and idle
// eviction. A lost lease cancels the upstream request. Call finish only after
// the response stream or upgrade has finished using the guest.
func TrackAdmission(ctx context.Context, catalog RuntimeCatalog, sandboxID, requestID string) (context.Context, func()) {
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		ticker := time.NewTicker(AdmissionTTL / 3)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				renewCtx, done := context.WithTimeout(ctx, AdmissionTTL/3)
				err := catalog.RenewAdmission(renewCtx, sandboxID, requestID)
				done()
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()
	_ = catalog.TouchSandboxActive(ctx, sandboxID, time.Now().UTC())
	return ctx, func() {
		cancel()
		cleanup, done := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer done()
		_ = catalog.TouchSandboxActive(cleanup, sandboxID, time.Now().UTC())
		_ = catalog.FinishAdmission(cleanup, sandboxID, requestID)
	}
}
