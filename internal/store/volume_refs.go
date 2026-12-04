package store

import (
	"context"
	"crypto/rand"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

func (s *SandboxRecord) volumeIDs() []string {
	var ids []string
	for _, v := range s.Volumes {
		ids = append(ids, v.VolumeID)
	}
	if s.PendingFork != nil {
		for _, child := range s.PendingFork.Children {
			for _, v := range child.Volumes {
				ids = append(ids, v.VolumeID)
			}
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

func ownerID(tenant string) string {
	if tenant == "" {
		return "local"
	}
	return tenant
}

func (v *VolumeRecord) prepareCreation() (WebhookEvent, error) {
	now := time.Now().UTC()
	if v.CreatedAt.IsZero() {
		v.CreatedAt = now
	}
	v.UpdatedAt = now
	v.StorageID = "data-" + rand.Text()
	return NewWebhookEvent("volume.created", v)
}

func (v *VolumeRecord) deletionEvent() (WebhookEvent, error) {
	return NewWebhookEvent("volume.deleted", map[string]string{"volumeId": v.VolumeID})
}

func (v *VolumeRecord) OwnedBy(tenant string) bool {
	return ownerID(v.TenantID) == ownerID(tenant)
}

func (m *MemoryMetadataStore) checkVolumeOwners(sbx *SandboxRecord) error {
	for _, id := range sbx.volumeIDs() {
		v, ok := m.volumes[id]
		if !ok || !v.OwnedBy(sbx.TenantID) {
			return ErrNotFound
		}
	}
	return nil
}

// The shared row locks last until the sandbox (or pending fork) referencing the
// volumes is durable. DeleteVolume takes a conflicting lock before reading users.
func lockOwnedVolumes(ctx context.Context, tx pgx.Tx, owner string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	rows, err := tx.Query(ctx, `SELECT volume_id FROM kt_volumes
		WHERE volume_id = ANY($1) AND COALESCE(NULLIF(tenant_id,''),'local') = $2
		ORDER BY volume_id FOR KEY SHARE`, ids, ownerID(owner))
	if err != nil {
		return err
	}
	found, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	if len(found) != len(ids) {
		return ErrNotFound
	}
	return nil
}

func (s *PostgresMetadataStore) writeWithVolumes(ctx context.Context, sbx *SandboxRecord, write func(context.Context, sqlExecutor, *SandboxRecord) error, event WebhookBuilder) error {
	ids := sbx.volumeIDs()
	if len(ids) == 0 {
		return s.writeAndEnqueue(ctx, sbx.TenantID, func(db sqlExecutor) error { return write(ctx, db, sbx) }, event)
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockOwnedVolumes(ctx, tx, sbx.TenantID, ids); err != nil {
			return err
		}
		if err := write(ctx, tx, sbx); err != nil {
			return err
		}
		return enqueueBuiltWebhook(ctx, tx, sbx.TenantID, event)
	})
}
