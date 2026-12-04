package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func (s *PostgresMetadataStore) SandboxNamesTaken(ctx context.Context, ids []string) (bool, error) {
	var taken bool
	err := s.pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM kt_sandboxes WHERE sandbox_id=ANY($1))", ids).Scan(&taken)
	return taken, err
}

func (m *MemoryMetadataStore) SandboxNamesTaken(_ context.Context, ids []string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, id := range ids {
		if _, ok := m.sandboxes[id]; ok {
			return true, nil
		}
	}
	return false, nil
}

// Abandon the exact pending fork after a branch-name conflict. Its private
// live checkpoint can now be collected. A suspended parent keeps its baseline.
func (s *PostgresMetadataStore) CancelConflictingFork(ctx context.Context, sourceID, operationID string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var raw []byte
		err := tx.QueryRow(ctx, "SELECT payload_json FROM kt_sandboxes WHERE sandbox_id=$1 FOR UPDATE", sourceID).Scan(&raw)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrStaleExecutionFence
		}
		if err != nil {
			return err
		}
		var source SandboxRecord
		if err := json.Unmarshal(raw, &source); err != nil {
			return err
		}
		fork := source.PendingFork
		if fork == nil || fork.OperationID != operationID {
			return ErrStaleExecutionFence
		}
		if source.State == SandboxStateRunning && fork.SnapshotID != source.ActiveSnapshotID {
			_, err = tx.Exec(ctx, `UPDATE kt_snapshots SET superseded=TRUE WHERE snapshot_id=$1 AND kind=$2
				AND source_sandbox_id=$3 AND bootstrap_token=$4 AND (NOT owner_bound OR tenant_id=$5)`,
				fork.SnapshotID, string(protocol.SnapshotKindLiveFork), sourceID, source.BootstrapToken, ownerID(source.TenantID))
			if err != nil {
				return err
			}
		}
		source.PendingFork = nil
		return updateSandbox(ctx, tx, &source)
	})
}

func (m *MemoryMetadataStore) CancelConflictingFork(_ context.Context, sourceID, operationID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	source := m.sandboxes[sourceID]
	fork := source.PendingFork
	if fork == nil || fork.OperationID != operationID {
		return ErrStaleExecutionFence
	}
	snap := m.snapshots[fork.SnapshotID]
	if source.State == SandboxStateRunning && fork.SnapshotID != source.ActiveSnapshotID && snap.Kind == protocol.SnapshotKindLiveFork &&
		snap.SourceSandboxID == sourceID && snap.BootstrapToken == source.BootstrapToken && (!snap.OwnerBound || snap.TenantID == ownerID(source.TenantID)) {
		snap.Superseded = true
		m.snapshots[fork.SnapshotID] = snap
	}
	source.PendingFork = nil
	source.UpdatedAt = time.Now().UTC()
	m.sandboxes[sourceID] = source
	return nil
}
