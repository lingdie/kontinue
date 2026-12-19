package store

import (
	"context"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func (c *MemoryRuntimeCatalog) PublishRoute(_ context.Context, route protocol.RouteRecord) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	route.OwnerKey = OwnerKey(route)
	if !c.canPublishLocked(route) {
		return ErrStaleExecutionFence
	}
	if cur, ok := c.routes[route.SandboxID]; ok {
		if cur.ExecutionID > route.ExecutionID || (cur.ExecutionID == route.ExecutionID && (cur.NodeID != route.NodeID || cur.SlotID != route.SlotID || cur.LifecycleID != route.LifecycleID)) {
			return ErrStaleExecutionFence
		}
	}
	c.routes[route.SandboxID] = route
	return nil
}

func (c *MemoryRuntimeCatalog) GetRoute(_ context.Context, sandboxID string) (*protocol.RouteRecord, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.routes[sandboxID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := r
	return &cp, nil
}

func (c *MemoryRuntimeCatalog) DeleteRouteFenced(_ context.Context, sandboxID string, executionID int64, slotID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.routes[sandboxID]; ok && (cur.ExecutionID != executionID || cur.SlotID != slotID) {
		return ErrStaleExecutionFence
	}
	delete(c.routes, sandboxID)
	return nil
}

func (c *MemoryRuntimeCatalog) AdmitRoute(_ context.Context, id, requestID string) (*protocol.RouteRecord, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.routes[id]
	if !ok || !c.canPublishLocked(r) {
		return nil, ErrNotFound
	}
	if c.admissions[id] == nil {
		c.admissions[id] = make(map[string]time.Time)
	}
	c.admissions[id][requestID] = time.Now().Add(AdmissionTTL)
	return &r, nil
}

func (c *MemoryRuntimeCatalog) RenewAdmission(_ context.Context, id, requestID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.routes[id]
	if !ok || !c.canPublishLocked(r) || !time.Now().Before(c.admissions[id][requestID]) {
		return ErrNotFound
	}
	c.admissions[id][requestID] = time.Now().Add(AdmissionTTL)
	return nil
}
func (c *MemoryRuntimeCatalog) FinishAdmission(_ context.Context, id, requestID string, activeAt time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !activeAt.IsZero() {
		c.activeAt[id] = activeAt
	}
	delete(c.admissions[id], requestID)
	if len(c.admissions[id]) == 0 {
		delete(c.admissions, id)
	}
	return nil
}
func (c *MemoryRuntimeCatalog) inflightLocked(id string) int64 {
	now := time.Now()
	for key, expires := range c.admissions[id] {
		if !now.Before(expires) {
			delete(c.admissions[id], key)
		}
	}
	return c.inflight[id] + int64(len(c.admissions[id]))
}

func (c *MemoryRuntimeCatalog) DrainRoute(_ context.Context, r protocol.RouteRecord, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.routes[r.SandboxID]; ok && (cur.SlotID != r.SlotID || cur.ExecutionID != r.ExecutionID || (r.LifecycleID != "" && cur.LifecycleID != r.LifecycleID)) {
		return ErrStaleExecutionFence
	}
	if c.inflightLocked(r.SandboxID) > 0 {
		return ErrTransitionLocked
	}
	delete(c.routes, r.SandboxID)
	return nil
}

func (c *MemoryRuntimeCatalog) TouchSandboxActive(_ context.Context, sandboxID string, at time.Time) error {
	c.mu.Lock()
	c.activeAt[sandboxID] = at
	c.mu.Unlock()
	return nil
}

func (c *MemoryRuntimeCatalog) AdjustInflight(_ context.Context, sandboxID string, delta int64) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.inflight[sandboxID] + delta
	if n <= 0 {
		delete(c.inflight, sandboxID)
		return 0, nil
	}
	c.inflight[sandboxID] = n
	return n, nil
}

func (c *MemoryRuntimeCatalog) Inflight(_ context.Context, sandboxID string) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inflightLocked(sandboxID), nil
}

func (c *MemoryRuntimeCatalog) GetLastActive(_ context.Context, sandboxID string) (time.Time, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.activeAt[sandboxID]
	return t, ok, nil
}
