package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// SnapshotCapture binds a storage name to the execution that can write its
// objects. The binding survives garbage collection because workers cache by name.
type SnapshotCapture struct {
	SnapshotID, TenantID, SourceID, LifecycleID, SlotID string
	ExecutionID                                         int64
	Kind                                                protocol.SnapshotKind
}

func (c SnapshotCapture) key() [32]byte {
	// Keep this encoding stable across upgrades. The name is the database key.
	raw, _ := json.Marshal([]string{"v1", c.TenantID, c.SourceID, strconv.FormatInt(c.ExecutionID, 10), c.LifecycleID, c.SlotID, string(c.Kind)})
	return sha256.Sum256(raw)
}

type snapshotClaim struct {
	key       [32]byte
	published bool
}

func (s *PostgresMetadataStore) ClaimSnapshot(ctx context.Context, c SnapshotCapture) (bool, error) {
	key := c.key()
	var published bool
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO kt_snapshot_claims(snapshot_id,capture_key)
            SELECT $1::text,$2::bytea WHERE NOT EXISTS (SELECT 1 FROM kt_snapshots WHERE snapshot_id=$1)
            ON CONFLICT DO NOTHING`, c.SnapshotID, key[:])
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var previous []byte
			err := tx.QueryRow(ctx, `SELECT capture_key,published FROM kt_snapshot_claims WHERE snapshot_id=$1`, c.SnapshotID).Scan(&previous, &published)
			// Older snapshots do not carry a per-execution claim.
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrSnapshotExists
			}
			if err != nil {
				return err
			}
			if !bytes.Equal(previous, key[:]) {
				return ErrSnapshotExists
			}
		}
		// A suspend, fork or template build records its target before it reaches
		// the worker. Protect that interval as well as captures in progress.
		if tag.RowsAffected() == 1 && c.Kind == protocol.SnapshotKindPersistent {
			var pending bool
			err := tx.QueryRow(ctx, `SELECT EXISTS(
                SELECT 1 FROM kt_sandboxes WHERE payload_json ? 'pendingSnapshotId' AND payload_json->>'pendingSnapshotId'=$1
                UNION ALL SELECT 1 FROM kt_sandboxes WHERE payload_json ? 'pendingFork' AND payload_json->'pendingFork'->>'snapshotId'=$1
                UNION ALL SELECT 1 FROM kt_templates WHERE build IS NOT NULL AND build->>'snapshotId'=$1)`, c.SnapshotID).Scan(&pending)
			if err != nil {
				return err
			}
			if pending {
				return ErrSnapshotExists
			}
		}
		if published || c.Kind != protocol.SnapshotKindPersistent {
			return nil
		}
		tag, err = tx.Exec(ctx, `UPDATE kt_sandboxes SET payload_json=jsonb_set(payload_json,'{pendingPersistentSnapshotId}',to_jsonb($2::text))
            WHERE sandbox_id=$1 AND state=$3 AND payload_json->>'lifecycleId'=$4 AND payload_json->>'currentSlotId'=$5
            AND (payload_json->>'executionId')::bigint=$6 AND COALESCE(NULLIF(payload_json->>'tenantId',''),'local')=$7
            AND COALESCE(payload_json->>'pendingPersistentSnapshotId','') IN ('',$2) AND NOT payload_json ? 'pendingFork'`,
			c.SourceID, c.SnapshotID, string(SandboxStateRunning), c.LifecycleID, c.SlotID, c.ExecutionID, c.TenantID)
		if err == nil && tag.RowsAffected() != 1 {
			return ErrTransitionLocked
		}
		return err
	})
	return published && err == nil, err
}

func (s *PostgresMetadataStore) PublishSnapshot(ctx context.Context, c SnapshotCapture, snap *SnapshotRecord, event WebhookBuilder) error {
	if !c.matchesSnapshot(snap) {
		return ErrStaleExecutionFence
	}
	key := c.key()
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE kt_snapshot_claims SET published=true WHERE snapshot_id=$1 AND capture_key=$2 AND NOT published`, c.SnapshotID, key[:])
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrSnapshotExists
		}
		if c.Kind == protocol.SnapshotKindPersistent {
			tag, err = tx.Exec(ctx, `UPDATE kt_sandboxes SET payload_json=payload_json-'pendingPersistentSnapshotId'
                WHERE sandbox_id=$1 AND state=$2 AND payload_json->>'lifecycleId'=$3 AND payload_json->>'pendingPersistentSnapshotId'=$4`,
				c.SourceID, string(SandboxStateRunning), c.LifecycleID, c.SnapshotID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return ErrStaleExecutionFence
			}
		}
		if err := insertSnapshot(ctx, tx, snap); err != nil {
			return err
		}
		return enqueueBuiltWebhook(ctx, tx, c.TenantID, event)
	})
}

func (c SnapshotCapture) matchesSnapshot(s *SnapshotRecord) bool {
	return s.SnapshotID == c.SnapshotID && s.TenantID == c.TenantID && s.SourceSandboxID == c.SourceID && s.Kind == c.Kind
}

func (m *MemoryMetadataStore) ClaimSnapshot(_ context.Context, c SnapshotCapture) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := c.key()
	previous, claimed := m.snapshotClaims[c.SnapshotID]
	if claimed {
		if previous.key != key {
			return false, ErrSnapshotExists
		}
		if previous.published {
			return true, nil
		}
	} else if _, ok := m.snapshots[c.SnapshotID]; ok {
		return false, ErrSnapshotExists
	}
	if !claimed && c.Kind == protocol.SnapshotKindPersistent {
		for _, sb := range m.sandboxes {
			if sb.PendingSnapshotID == c.SnapshotID || (sb.PendingFork != nil && sb.PendingFork.SnapshotID == c.SnapshotID) {
				return false, ErrSnapshotExists
			}
		}
		for _, tpl := range m.templates {
			if tpl.Build != nil && tpl.Build.SnapshotID == c.SnapshotID {
				return false, ErrSnapshotExists
			}
		}
	}
	if c.Kind == protocol.SnapshotKindPersistent {
		sb, ok := m.sandboxes[c.SourceID]
		sameExecution := ok && sb.LifecycleID == c.LifecycleID && sb.ExecutionID == c.ExecutionID && sb.CurrentSlotID == c.SlotID && ownerID(sb.TenantID) == c.TenantID
		busy := sb.PendingFork != nil || (sb.PendingPersistentSnapshotID != "" && sb.PendingPersistentSnapshotID != c.SnapshotID)
		if !sameExecution || sb.State != SandboxStateRunning || busy {
			return false, ErrTransitionLocked
		}
		sb.PendingPersistentSnapshotID = c.SnapshotID
		m.sandboxes[c.SourceID] = sb
	}
	m.snapshotClaims[c.SnapshotID] = snapshotClaim{key: key}
	return false, nil
}

func (m *MemoryMetadataStore) PublishSnapshot(_ context.Context, c SnapshotCapture, snap *SnapshotRecord, event WebhookBuilder) error {
	if !c.matchesSnapshot(snap) {
		return ErrStaleExecutionFence
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	claim, ok := m.snapshotClaims[c.SnapshotID]
	if !ok || claim.key != c.key() || claim.published {
		return ErrSnapshotExists
	}
	sb := m.sandboxes[c.SourceID]
	if c.Kind == protocol.SnapshotKindPersistent && (sb.State != SandboxStateRunning || sb.LifecycleID != c.LifecycleID || sb.PendingPersistentSnapshotID != c.SnapshotID) {
		return ErrStaleExecutionFence
	}
	if err := m.insertSnapshotLocked(snap, event); err != nil {
		return err
	}
	if c.Kind == protocol.SnapshotKindPersistent {
		sb.PendingPersistentSnapshotID = ""
		m.sandboxes[c.SourceID] = sb
	}
	claim.published = true
	m.snapshotClaims[c.SnapshotID] = claim
	return nil
}
