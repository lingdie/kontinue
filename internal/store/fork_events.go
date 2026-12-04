package store

import (
	"context"
	"errors"
	"slices"

	"github.com/jackc/pgx/v5"
)

// ForkEventIntent survives deletion of the source or its branches. Original
// child order and operation identity fence recovery against name reuse.
type ForkEventIntent struct {
	OperationID, TenantID string
	ChildIDs              []string
}

func forkEventIntent(source *SandboxRecord, children []*SandboxRecord) ForkEventIntent {
	intent := ForkEventIntent{OperationID: source.PendingFork.OperationID, TenantID: ownerID(source.TenantID), ChildIDs: make([]string, len(children))}
	for i, child := range children {
		intent.ChildIDs[i] = child.SandboxID
	}
	return intent
}

func (s *PostgresMetadataStore) ListForkEventIntents(ctx context.Context) ([]ForkEventIntent, error) {
	rows, err := s.pool.Query(ctx, "SELECT operation_id,tenant_id,child_ids FROM kt_fork_events")
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[ForkEventIntent])
}

func (s *PostgresMetadataStore) FinishForkEvent(ctx context.Context, operationID string, build WebhookBuilder) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var tenant string
		err := tx.QueryRow(ctx, "DELETE FROM kt_fork_events WHERE operation_id=$1 RETURNING tenant_id", operationID).Scan(&tenant)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // A concurrent caller or the reconciler already finished.
		}
		if err != nil {
			return err
		}
		return enqueueBuiltWebhook(ctx, tx, tenant, build)
	})
}

func (m *MemoryMetadataStore) ListForkEventIntents(_ context.Context) ([]ForkEventIntent, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]ForkEventIntent, 0, len(m.forkEvents))
	for _, intent := range m.forkEvents {
		intent.ChildIDs = slices.Clone(intent.ChildIDs)
		out = append(out, intent)
	}
	return out, nil
}

func (m *MemoryMetadataStore) FinishForkEvent(_ context.Context, operationID string, build WebhookBuilder) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	intent, ok := m.forkEvents[operationID]
	if !ok {
		return nil
	}
	if err := m.buildWebhookLocked(intent.TenantID, build); err != nil {
		return err
	}
	delete(m.forkEvents, operationID)
	return nil
}
