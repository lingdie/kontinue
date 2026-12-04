package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
)

const schemaDDL = `
CREATE TABLE IF NOT EXISTS kt_volume_store (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    store_id TEXT NOT NULL CHECK (store_id <> '')
);

CREATE TABLE IF NOT EXISTS kt_templates (
    template_id        TEXT PRIMARY KEY,
    name               TEXT NOT NULL,
    base_image         TEXT NOT NULL,
    warmup_script      TEXT NOT NULL DEFAULT '',
    tier               TEXT NOT NULL DEFAULT 'default',
    pin_in_l1_tmpfs    BOOLEAN NOT NULL DEFAULT TRUE,
    trace_hot_pages    BOOLEAN NOT NULL DEFAULT TRUE,
    phase              TEXT NOT NULL,
    golden_snapshot_id TEXT NOT NULL DEFAULT '',
    status_message     TEXT NOT NULL DEFAULT '',
    created_at         TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL
);

ALTER TABLE kt_templates ADD COLUMN IF NOT EXISTS build JSONB;
ALTER TABLE kt_templates ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'local';
ALTER TABLE kt_templates ADD COLUMN IF NOT EXISTS details JSONB NOT NULL DEFAULT '{}'::jsonb;

CREATE TABLE IF NOT EXISTS kt_snapshot_claims (
    snapshot_id TEXT PRIMARY KEY,
    capture_key BYTEA NOT NULL,
    published BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS kt_snapshots (
    snapshot_id        TEXT PRIMARY KEY,
    tenant_id          TEXT NOT NULL DEFAULT 'local',
    kind               TEXT NOT NULL,
    template_id        TEXT NOT NULL DEFAULT '',
    source_sandbox_id  TEXT NOT NULL DEFAULT '',
    parent_snapshot_id TEXT NOT NULL DEFAULT '',
    base_image         TEXT NOT NULL,
    manifest_uri       TEXT NOT NULL,
    origin_node_id     TEXT NOT NULL,
    origin_peer_addr   TEXT NOT NULL DEFAULT '',
    total_memory_bytes BIGINT NOT NULL DEFAULT 0,
    dirty_memory_bytes BIGINT NOT NULL DEFAULT 0,
    dirty_chunks       INT NOT NULL DEFAULT 0,
    reused_chunks      INT NOT NULL DEFAULT 0,
    superseded         BOOLEAN NOT NULL DEFAULT FALSE,
    bootstrap_token    TEXT NOT NULL DEFAULT '',
    fingerprint_json   JSONB NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL
);

ALTER TABLE kt_snapshots ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'local';
ALTER TABLE kt_snapshots ADD COLUMN IF NOT EXISTS egress_policy JSONB;
ALTER TABLE kt_snapshots ADD COLUMN IF NOT EXISTS source_execution_id BIGINT NOT NULL DEFAULT 0;
ALTER TABLE kt_snapshots ADD COLUMN IF NOT EXISTS manifest_digest TEXT NOT NULL DEFAULT '';
ALTER TABLE kt_snapshots ADD COLUMN IF NOT EXISTS carrier_tier TEXT NOT NULL DEFAULT '';
ALTER TABLE kt_snapshots ADD COLUMN IF NOT EXISTS owner_bound BOOLEAN NOT NULL DEFAULT FALSE;
CREATE INDEX IF NOT EXISTS idx_kt_unbound_golden_snapshots ON kt_snapshots(template_id)
    WHERE kind='GoldenTemplate' AND NOT owner_bound;

UPDATE kt_snapshots s SET tenant_id=COALESCE(NULLIF(t.tenant_id,''),'local'), owner_bound=TRUE
FROM kt_templates t
WHERE s.kind='GoldenTemplate' AND NOT s.owner_bound AND t.template_id=s.template_id
  AND (s.snapshot_id=t.golden_snapshot_id OR s.snapshot_id=t.build->>'snapshotId'
       OR t.details->'history' @> jsonb_build_array(jsonb_build_object('snapshotId', s.snapshot_id)));

CREATE TABLE IF NOT EXISTS kt_sandboxes (
    sandbox_id            TEXT PRIMARY KEY,
    payload_json          JSONB NOT NULL,
    state                 TEXT NOT NULL,
    active_snapshot_id    TEXT NOT NULL DEFAULT '',
    updated_at            TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_kt_pending_suspend_name ON kt_sandboxes ((payload_json->>'pendingSnapshotId'))
    WHERE payload_json ? 'pendingSnapshotId';
CREATE INDEX IF NOT EXISTS idx_kt_pending_fork_name ON kt_sandboxes ((payload_json->'pendingFork'->>'snapshotId'))
    WHERE payload_json ? 'pendingFork';
CREATE INDEX IF NOT EXISTS idx_kt_template_build_snapshot ON kt_templates ((build->>'snapshotId'))
    WHERE build IS NOT NULL;

CREATE TABLE IF NOT EXISTS kt_sandbox_delete_receipts (
    sandbox_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (sandbox_id, tenant_id)
);
CREATE INDEX IF NOT EXISTS idx_kt_sandbox_delete_expiry ON kt_sandbox_delete_receipts(expires_at);

CREATE TABLE IF NOT EXISTS kt_fork_events (
    operation_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    child_ids TEXT[] NOT NULL
);

CREATE TABLE IF NOT EXISTS kt_fork_receipts (
    source_id TEXT NOT NULL REFERENCES kt_sandboxes(sandbox_id) ON DELETE CASCADE,
    request_key TEXT NOT NULL,
    receipt JSONB NOT NULL,
    PRIMARY KEY (source_id, request_key)
);

CREATE TABLE IF NOT EXISTS kt_volumes (
    volume_id  TEXT PRIMARY KEY,
    tenant_id  TEXT NOT NULL,
    payload_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

ALTER TABLE kt_volumes ADD COLUMN IF NOT EXISTS storage_id TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS kt_webhooks (
    webhook_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    url TEXT NOT NULL,
    events_json JSONB NOT NULL,
    secret TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_kt_webhooks_tenant ON kt_webhooks(tenant_id);
CREATE TABLE IF NOT EXISTS kt_webhook_deliveries (
    webhook_id TEXT NOT NULL REFERENCES kt_webhooks(webhook_id) ON DELETE CASCADE,
    event_id TEXT NOT NULL,
    payload BYTEA NOT NULL,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    generation BIGINT NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (webhook_id, event_id)
);
CREATE INDEX IF NOT EXISTS idx_kt_webhook_deliveries_due ON kt_webhook_deliveries(available_at);

CREATE UNIQUE INDEX IF NOT EXISTS idx_kt_sandboxes_create_key
ON kt_sandboxes ((payload_json->>'createKey')) WHERE payload_json ? 'createKey';
CREATE INDEX IF NOT EXISTS idx_kt_sandboxes_tenant_page ON kt_sandboxes
((COALESCE(NULLIF(payload_json->>'tenantId',''),'local')), sandbox_id COLLATE "C");
CREATE INDEX IF NOT EXISTS idx_kt_sandboxes_state ON kt_sandboxes(state);
CREATE INDEX IF NOT EXISTS idx_kt_snapshots_superseded ON kt_snapshots(superseded);
`

// PostgresMetadataStore implements MetadataStore backed by PostgreSQL (pgxpool).
type PostgresMetadataStore struct {
	pool          *pgxpool.Pool
	locks         *pgxpool.Pool
	snapshotLocks *pgxpool.Pool
}

type templateDetails struct {
	Version   int                   `json:"version"`
	Tags      map[string]string     `json:"tags,omitempty"`
	History   []TemplateBuildRecord `json:"history,omitempty"`
	BuildLogs []string              `json:"buildLogs,omitempty"`
}

func marshalTemplateDetails(tpl *TemplateRecord) []byte {
	raw, _ := json.Marshal(templateDetails{Version: tpl.Version, Tags: tpl.Tags, History: tpl.History, BuildLogs: tpl.BuildLogs})
	return raw
}

func unmarshalTemplateDetails(raw []byte, tpl *TemplateRecord) error {
	if len(raw) == 0 {
		return nil
	}
	var details templateDetails
	if err := json.Unmarshal(raw, &details); err != nil {
		return err
	}
	tpl.Version = details.Version
	if tpl.Version == 0 {
		tpl.Version = 1
	}
	tpl.Tags = details.Tags
	tpl.History = details.History
	tpl.BuildLogs = details.BuildLogs
	return nil
}

func NewPostgresMetadataStore(ctx context.Context, connString string) (*PostgresMetadataStore, error) {
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	// Keep lock holders from exhausting the connections used for metadata writes.
	cfg := pool.Config()
	cfg.MaxConns = max(cfg.MaxConns, 4)
	locks, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		pool.Close()
		return nil, err
	}
	// Publishers can already hold a lifecycle lock while waiting for GC.
	snapshotLocks, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		locks.Close()
		pool.Close()
		return nil, err
	}
	return &PostgresMetadataStore{pool: pool, locks: locks, snapshotLocks: snapshotLocks}, nil
}

func (s *PostgresMetadataStore) Close() { s.snapshotLocks.Close(); s.locks.Close(); s.pool.Close() }

func (s *PostgresMetadataStore) Ping(ctx context.Context) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	var writable bool
	err = conn.QueryRow(ctx, "SELECT NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean").Scan(&writable)
	if err == nil && !writable {
		// Discard this connection so the next probe can resolve the writer
		// endpoint again after a Service or DNS cutover.
		_ = conn.Hijack().Close(ctx)
		return errors.New("PostgreSQL metadata endpoint is read-only")
	}
	conn.Release()
	return err
}

func (s *PostgresMetadataStore) Migrate(ctx context.Context) error {
	return s.migrate(ctx, nil)
}

// MigrateVolumeStore binds the database to the site's shared filesystem before
// an API replica can serve requests. Administrative migrations leave it intact.
func (s *PostgresMetadataStore) MigrateVolumeStore(ctx context.Context, id string) error {
	if id != "" && !protocol.ValidVolumeStoreID(id) {
		return errors.New("invalid shared volume store identifier")
	}
	return s.migrate(ctx, &id)
}

func (s *PostgresMetadataStore) migrate(ctx context.Context, volumeStoreID *string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Multiple API replicas can start against a new database together.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryKey("kontinue:schema-migration")); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, schemaDDL); err != nil {
			return err
		}
		if volumeStoreID == nil {
			return nil
		}
		if *volumeStoreID != "" {
			if _, err := tx.Exec(ctx, `INSERT INTO kt_volume_store (store_id) VALUES ($1) ON CONFLICT (singleton) DO NOTHING`, *volumeStoreID); err != nil {
				return err
			}
		}
		var stored string
		if err := tx.QueryRow(ctx, `SELECT COALESCE((SELECT store_id FROM kt_volume_store WHERE singleton), '')`).Scan(&stored); err != nil {
			return err
		}
		if stored != *volumeStoreID {
			return errors.New("configured shared volume store differs from the metadata database")
		}
		return nil
	})
}

func advisoryKey(name string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(name))
	return int64(h.Sum64() & 0x7fffffffffffffff)
}

// TryLeader holds a session-scoped pg_try_advisory_lock on a dedicated connection
// so multi-replica apiservers do not double-run replenish / eviction sweeps.
func (s *PostgresMetadataStore) TryLeader(ctx context.Context, name string) (func(), bool, error) {
	acquireCtx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "postgres.acquire_advisory_connection")
	conn, err := s.locks.Acquire(acquireCtx)
	telemetry.EndSpan(span, err)
	if err != nil {
		return nil, false, err
	}
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, advisoryKey(name)).Scan(&ok); err != nil {
		_ = conn.Conn().Close(context.Background())
		conn.Release()
		return nil, false, err
	}
	if !ok {
		conn.Release()
		return func() {}, false, nil
	}
	released := false
	return func() {
		if released {
			return
		}
		released = true
		if _, err := conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, advisoryKey(name)); err != nil {
			_ = conn.Conn().Close(context.Background())
		}
		conn.Release()
	}, true, nil
}

func (s *PostgresMetadataStore) CreateTemplate(ctx context.Context, tpl *TemplateRecord) error {
	now := time.Now().UTC().Truncate(time.Microsecond)
	if tpl.CreatedAt.IsZero() {
		tpl.CreatedAt = now
	}
	if tpl.Version == 0 {
		tpl.Version = 1
	}
	tpl.UpdatedAt = now
	_, err := s.pool.Exec(ctx, `
		INSERT INTO kt_templates (
			template_id, name, base_image, warmup_script, tier, pin_in_l1_tmpfs,
			trace_hot_pages, phase, golden_snapshot_id, status_message, created_at, updated_at, build, tenant_id, details
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`,
		tpl.TemplateID, tpl.Name, tpl.BaseImage, tpl.WarmupScript, tpl.Tier, tpl.PinInL1Tmpfs,
		tpl.TraceHotPages, tpl.Phase, tpl.GoldenSnapshotID, tpl.StatusMessage, tpl.CreatedAt, tpl.UpdatedAt, tpl.Build, tpl.TenantID, marshalTemplateDetails(tpl),
	)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ErrTransitionLocked
	}
	return err
}

func (s *PostgresMetadataStore) GetTemplate(ctx context.Context, templateID string) (*TemplateRecord, error) {
	return postgresSandboxSources{s.pool}.GetTemplate(ctx, templateID)
}

func (s postgresSandboxSources) GetTemplate(ctx context.Context, templateID string) (*TemplateRecord, error) {
	var t TemplateRecord
	var details []byte
	err := s.db.QueryRow(ctx, `
		SELECT template_id, name, base_image, warmup_script, tier, pin_in_l1_tmpfs,
		       trace_hot_pages, phase, golden_snapshot_id, status_message, created_at, updated_at, build, tenant_id, details
		FROM kt_templates WHERE template_id = $1`, templateID,
	).Scan(
		&t.TemplateID, &t.Name, &t.BaseImage, &t.WarmupScript, &t.Tier, &t.PinInL1Tmpfs,
		&t.TraceHotPages, &t.Phase, &t.GoldenSnapshotID, &t.StatusMessage, &t.CreatedAt, &t.UpdatedAt, &t.Build, &t.TenantID, &details,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if err := unmarshalTemplateDetails(details, &t); err != nil {
		return nil, err
	}
	return &t, nil
}

func (s *PostgresMetadataStore) SaveTemplateBuild(ctx context.Context, t *TemplateRecord) error {
	t.UpdatedAt = time.Now().UTC().Truncate(time.Microsecond)
	tag, err := s.pool.Exec(ctx, `UPDATE kt_templates SET phase=$2,golden_snapshot_id=$3,status_message=$4,build=$5,details=$6,updated_at=$7 WHERE template_id=$1`, t.TemplateID, t.Phase, t.GoldenSnapshotID, t.StatusMessage, t.Build, marshalTemplateDetails(t), t.UpdatedAt)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrNotFound
	}
	return err
}

func (s *PostgresMetadataStore) UpdateTemplate(ctx context.Context, t *TemplateRecord, event WebhookBuilder) error {
	t.UpdatedAt = time.Now().UTC().Truncate(time.Microsecond)
	return s.writeAndEnqueue(ctx, t.TenantID, func(db sqlExecutor) error {
		tag, err := db.Exec(ctx, `
		UPDATE kt_templates SET name=$2,base_image=$3,warmup_script=$4,tier=$5,pin_in_l1_tmpfs=$6,
		trace_hot_pages=$7,phase=$8,golden_snapshot_id=$9,status_message=$10,build=$11,details=$12,updated_at=$13
		WHERE template_id=$1 AND tenant_id=$14`,
			t.TemplateID, t.Name, t.BaseImage, t.WarmupScript, t.Tier, t.PinInL1Tmpfs,
			t.TraceHotPages, t.Phase, t.GoldenSnapshotID, t.StatusMessage, t.Build, marshalTemplateDetails(t), t.UpdatedAt, t.TenantID)
		if err == nil && tag.RowsAffected() != 1 {
			return ErrNotFound
		}
		return err
	}, event)
}

func (s *PostgresMetadataStore) DeleteTemplate(ctx context.Context, templateID string) error {
	event, err := NewWebhookEvent("template.deleted", map[string]string{"templateId": templateID})
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var owner string
		err := tx.QueryRow(ctx, `DELETE FROM kt_templates WHERE template_id=$1 RETURNING tenant_id`, templateID).Scan(&owner)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		_, err = enqueueWebhook(ctx, tx, ownerID(owner), event)
		return err
	})
}

func (s *PostgresMetadataStore) ListPendingTemplateIDs(ctx context.Context) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT template_id FROM kt_templates WHERE build IS NOT NULL`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (s *PostgresMetadataStore) ListTemplates(ctx context.Context) ([]TemplateRecord, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT template_id, name, base_image, warmup_script, tier, pin_in_l1_tmpfs,
		       trace_hot_pages, phase, golden_snapshot_id, status_message, created_at, updated_at, tenant_id, details
		FROM kt_templates ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TemplateRecord
	for rows.Next() {
		var t TemplateRecord
		var details []byte
		if err := rows.Scan(
			&t.TemplateID, &t.Name, &t.BaseImage, &t.WarmupScript, &t.Tier, &t.PinInL1Tmpfs,
			&t.TraceHotPages, &t.Phase, &t.GoldenSnapshotID, &t.StatusMessage, &t.CreatedAt, &t.UpdatedAt, &t.TenantID, &details,
		); err != nil {
			return nil, err
		}
		if err := unmarshalTemplateDetails(details, &t); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *PostgresMetadataStore) LockSnapshotSet(ctx context.Context, exclusive bool) (func(), error) {
	tx, err := s.snapshotLocks.Begin(ctx)
	if err != nil {
		return nil, err
	}
	release := func() {
		clean, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(clean)
	}
	if err := lockSnapshotSet(ctx, tx, exclusive); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func lockSnapshotSet(ctx context.Context, tx pgx.Tx, exclusive bool) error {
	query := "SELECT pg_advisory_xact_lock_shared($1)"
	if exclusive {
		query = "SELECT pg_advisory_xact_lock($1)"
	}
	_, err := tx.Exec(ctx, query, advisoryKey("snapshot-publications"))
	return err
}

func (s *PostgresMetadataStore) CreateSnapshot(ctx context.Context, snap *SnapshotRecord) error {
	return insertSnapshot(ctx, s.pool, snap)
}

func insertSnapshot(ctx context.Context, db sqlExecutor, snap *SnapshotRecord) error {
	if snap.CreatedAt.IsZero() {
		snap.CreatedAt = time.Now().UTC().Truncate(time.Microsecond)
	}
	snap.OwnerBound = snap.TenantID != ""
	fpRaw, _ := json.Marshal(snap.Fingerprint)
	_, err := db.Exec(ctx, `
		INSERT INTO kt_snapshots (
			snapshot_id, tenant_id, owner_bound, kind, template_id, source_sandbox_id, parent_snapshot_id,
			base_image, manifest_uri, origin_node_id, origin_peer_addr,
			total_memory_bytes, dirty_memory_bytes, dirty_chunks, reused_chunks,
			superseded, bootstrap_token, fingerprint_json, created_at, egress_policy, source_execution_id, carrier_tier, manifest_digest
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23)`,
		snap.SnapshotID, snap.TenantID, snap.OwnerBound, string(snap.Kind), snap.TemplateID, snap.SourceSandboxID, snap.ParentSnapshotID,
		snap.BaseImage, snap.ManifestURI, snap.OriginNodeID, snap.OriginPeerAddr,
		snap.TotalMemoryBytes, snap.DirtyMemoryBytes, snap.DirtyChunks, snap.ReusedChunks,
		snap.Superseded, snap.BootstrapToken, fpRaw, snap.CreatedAt, snap.EgressPolicy, snap.SourceExecutionID, snap.CarrierTier, snap.ManifestDigest,
	)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ErrSnapshotExists
	}
	return err
}

func (s *PostgresMetadataStore) GetSnapshot(ctx context.Context, snapshotID string) (*SnapshotRecord, error) {
	return postgresSandboxSources{s.pool}.GetSnapshot(ctx, snapshotID)
}

func (s postgresSandboxSources) GetSnapshot(ctx context.Context, snapshotID string) (*SnapshotRecord, error) {
	var snap SnapshotRecord
	var kindStr string
	var fpRaw []byte
	err := s.db.QueryRow(ctx, `
		SELECT snapshot_id, tenant_id, owner_bound, kind, template_id, source_sandbox_id, parent_snapshot_id,
		       base_image, manifest_uri, origin_node_id, origin_peer_addr,
		       total_memory_bytes, dirty_memory_bytes, dirty_chunks, reused_chunks,
		       superseded, bootstrap_token, fingerprint_json, created_at, egress_policy, source_execution_id, carrier_tier, manifest_digest
		FROM kt_snapshots WHERE snapshot_id = $1`, snapshotID,
	).Scan(
		&snap.SnapshotID, &snap.TenantID, &snap.OwnerBound, &kindStr, &snap.TemplateID, &snap.SourceSandboxID, &snap.ParentSnapshotID,
		&snap.BaseImage, &snap.ManifestURI, &snap.OriginNodeID, &snap.OriginPeerAddr,
		&snap.TotalMemoryBytes, &snap.DirtyMemoryBytes, &snap.DirtyChunks, &snap.ReusedChunks,
		&snap.Superseded, &snap.BootstrapToken, &fpRaw, &snap.CreatedAt, &snap.EgressPolicy, &snap.SourceExecutionID, &snap.CarrierTier, &snap.ManifestDigest,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	snap.Kind = toSnapshotKind(kindStr)
	if err := json.Unmarshal(fpRaw, &snap.Fingerprint); err != nil {
		return nil, fmt.Errorf("decode snapshot %s fingerprint: %w", snap.SnapshotID, err)
	}
	return &snap, nil
}

func (s *PostgresMetadataStore) MarkSnapshotSuperseded(ctx context.Context, snapshotID string) error {
	_, err := s.pool.Exec(ctx, `UPDATE kt_snapshots SET superseded = TRUE WHERE snapshot_id = $1`, snapshotID)
	return err
}

func (s *PostgresMetadataStore) ListGCandidateSnapshots(ctx context.Context) ([]SnapshotRecord, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT s.snapshot_id, s.tenant_id, s.owner_bound, s.kind, s.template_id, s.source_sandbox_id, s.parent_snapshot_id,
		       s.base_image, s.manifest_uri, s.origin_node_id, s.origin_peer_addr,
		       s.total_memory_bytes, s.dirty_memory_bytes, s.dirty_chunks, s.reused_chunks,
		       s.superseded, s.bootstrap_token, s.fingerprint_json, s.created_at, s.egress_policy, s.source_execution_id, s.carrier_tier, s.manifest_digest
		FROM kt_snapshots s
		WHERE s.superseded = TRUE
		  AND NOT EXISTS (SELECT 1 FROM kt_sandboxes b WHERE b.active_snapshot_id = s.snapshot_id)
		  AND NOT EXISTS (SELECT 1 FROM kt_snapshots c WHERE c.parent_snapshot_id = s.snapshot_id)
		  AND NOT EXISTS (SELECT 1 FROM kt_templates t WHERE t.golden_snapshot_id = s.snapshot_id)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SnapshotRecord
	for rows.Next() {
		var snap SnapshotRecord
		var kindStr string
		var fpRaw []byte
		if err := rows.Scan(
			&snap.SnapshotID, &snap.TenantID, &snap.OwnerBound, &kindStr, &snap.TemplateID, &snap.SourceSandboxID, &snap.ParentSnapshotID,
			&snap.BaseImage, &snap.ManifestURI, &snap.OriginNodeID, &snap.OriginPeerAddr,
			&snap.TotalMemoryBytes, &snap.DirtyMemoryBytes, &snap.DirtyChunks, &snap.ReusedChunks,
			&snap.Superseded, &snap.BootstrapToken, &fpRaw, &snap.CreatedAt, &snap.EgressPolicy, &snap.SourceExecutionID, &snap.CarrierTier, &snap.ManifestDigest,
		); err != nil {
			return nil, err
		}
		snap.Kind = toSnapshotKind(kindStr)
		if err := json.Unmarshal(fpRaw, &snap.Fingerprint); err != nil {
			return nil, fmt.Errorf("decode snapshot %s fingerprint: %w", snap.SnapshotID, err)
		}
		out = append(out, snap)
	}
	return out, rows.Err()
}

// API process loss releases its advisory lock while the worker can still be
// uploading. The sandbox intent identifies the capture across that gap.
func (s *PostgresMetadataStore) UnpublishedSnapshot(ctx context.Context) (string, error) {
	var id string
	err := s.pool.QueryRow(ctx, `
        SELECT p.id FROM kt_sandboxes AS b
        CROSS JOIN LATERAL (VALUES (b.payload_json->>'pendingSnapshotId'), (b.payload_json->>'pendingPersistentSnapshotId'),
                                   (b.payload_json->'pendingFork'->>'snapshotId')) AS p(id)
        WHERE p.id <> '' AND NOT EXISTS (SELECT 1 FROM kt_snapshots s WHERE s.snapshot_id=p.id)
        UNION ALL
        SELECT t.build->>'snapshotId' FROM kt_templates AS t
        WHERE t.phase=$1 AND t.build IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM kt_snapshots s WHERE s.snapshot_id=t.build->>'snapshotId')
        LIMIT 1`, TemplateCapturing).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return id, err
}

func (s *PostgresMetadataStore) ListAllSnapshots(ctx context.Context) ([]SnapshotRecord, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT snapshot_id, tenant_id, owner_bound, kind, template_id, source_sandbox_id, parent_snapshot_id,
		       base_image, manifest_uri, origin_node_id, origin_peer_addr,
		       total_memory_bytes, dirty_memory_bytes, dirty_chunks, reused_chunks,
		       superseded, bootstrap_token, fingerprint_json, created_at, egress_policy, source_execution_id, carrier_tier, manifest_digest
		FROM kt_snapshots`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SnapshotRecord
	for rows.Next() {
		var snap SnapshotRecord
		var kindStr string
		var fpRaw []byte
		if err := rows.Scan(
			&snap.SnapshotID, &snap.TenantID, &snap.OwnerBound, &kindStr, &snap.TemplateID, &snap.SourceSandboxID, &snap.ParentSnapshotID,
			&snap.BaseImage, &snap.ManifestURI, &snap.OriginNodeID, &snap.OriginPeerAddr,
			&snap.TotalMemoryBytes, &snap.DirtyMemoryBytes, &snap.DirtyChunks, &snap.ReusedChunks,
			&snap.Superseded, &snap.BootstrapToken, &fpRaw, &snap.CreatedAt, &snap.EgressPolicy, &snap.SourceExecutionID, &snap.CarrierTier, &snap.ManifestDigest,
		); err != nil {
			return nil, err
		}
		snap.Kind = toSnapshotKind(kindStr)
		if err := json.Unmarshal(fpRaw, &snap.Fingerprint); err != nil {
			return nil, fmt.Errorf("decode snapshot %s fingerprint: %w", snap.SnapshotID, err)
		}
		out = append(out, snap)
	}
	return out, rows.Err()
}

func (s *PostgresMetadataStore) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	_, err := s.pool.Exec(ctx, `WITH deleted AS (DELETE FROM kt_snapshots WHERE snapshot_id=$1 RETURNING snapshot_id)
        INSERT INTO kt_snapshot_claims(snapshot_id,capture_key,published)
        SELECT snapshot_id,''::bytea,true FROM deleted ON CONFLICT DO NOTHING`, snapshotID)
	return err
}

// Both the ordinary metadata pool and a creation transaction can read sources.
type postgresSandboxSources struct {
	db interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	}
}

// Keep the GC read lock, source queries and reference insert on one connection.
// A collector waiting for an exclusive lock observes the committed reference.
func (s *PostgresMetadataStore) CreateSandboxFromSnapshot(ctx context.Context, build SandboxIntentBuilder) error {
	return pgx.BeginFunc(ctx, s.snapshotLocks, func(tx pgx.Tx) error {
		if err := lockSnapshotSet(ctx, tx, false); err != nil {
			return err
		}
		sb, err := build(postgresSandboxSources{tx})
		if err != nil {
			return err
		}
		if err := lockOwnedVolumes(ctx, tx, sb.TenantID, sb.volumeIDs()); err != nil {
			return err
		}
		return insertSandbox(ctx, tx, sb)
	})
}

func (s *PostgresMetadataStore) CreateSandbox(ctx context.Context, sbx *SandboxRecord) error {
	return s.writeWithVolumes(ctx, sbx, insertSandbox, nil)
}

type sqlExecutor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func insertSandbox(ctx context.Context, db sqlExecutor, sbx *SandboxRecord) error {
	now := time.Now().UTC()
	if sbx.CreatedAt.IsZero() {
		sbx.CreatedAt = now
	}
	sbx.UpdatedAt = now
	raw, err := json.Marshal(sbx)
	if err != nil {
		return err
	}
	_, err = db.Exec(ctx, `
		INSERT INTO kt_sandboxes (sandbox_id, payload_json, state, active_snapshot_id, updated_at)
		VALUES ($1, $2, $3, $4, $5)`,
		sbx.SandboxID, raw, string(sbx.State), sbx.ActiveSnapshotID, sbx.UpdatedAt,
	)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ErrSandboxExists
	}
	return err
}

func (s *PostgresMetadataStore) GetSandbox(ctx context.Context, sandboxID string) (*SandboxRecord, error) {
	return postgresSandboxSources{s.pool}.GetSandbox(ctx, sandboxID)
}

func (s postgresSandboxSources) GetSandbox(ctx context.Context, sandboxID string) (*SandboxRecord, error) {
	var raw []byte
	err := s.db.QueryRow(ctx, `SELECT payload_json FROM kt_sandboxes WHERE sandbox_id = $1`, sandboxID).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var sbx SandboxRecord
	if err := json.Unmarshal(raw, &sbx); err != nil {
		return nil, err
	}
	return &sbx, nil
}

func (s *PostgresMetadataStore) ListSandboxes(ctx context.Context) ([]SandboxRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT payload_json FROM kt_sandboxes ORDER BY updated_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SandboxRecord
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var sandbox SandboxRecord
		if err := json.Unmarshal(raw, &sandbox); err != nil {
			return nil, err
		}
		out = append(out, sandbox)
	}
	return out, rows.Err()
}

func (s *PostgresMetadataStore) SaveSandbox(ctx context.Context, sbx *SandboxRecord) error {
	return s.SaveSandboxWithEvent(ctx, sbx, nil)
}

func (s *PostgresMetadataStore) SaveSandboxWithEvent(ctx context.Context, sbx *SandboxRecord, event WebhookBuilder) error {
	// Cleanup must also work for legacy records with dangling volume references.
	if sbx.State == SandboxStateFailed || sbx.State == SandboxStateDeleting {
		return s.writeAndEnqueue(ctx, sbx.TenantID, func(db sqlExecutor) error { return updateSandbox(ctx, db, sbx) }, event)
	}
	return s.writeWithVolumes(ctx, sbx, updateSandbox, event)
}

func updateSandbox(ctx context.Context, db sqlExecutor, sbx *SandboxRecord) error {
	sbx.UpdatedAt = time.Now().UTC()
	raw, err := json.Marshal(sbx)
	if err != nil {
		return err
	}
	tag, err := db.Exec(ctx, `
		UPDATE kt_sandboxes
		SET payload_json = $2, state = $3, active_snapshot_id = $4, updated_at = $5
		WHERE sandbox_id = $1`,
		sbx.SandboxID, raw, string(sbx.State), sbx.ActiveSnapshotID, sbx.UpdatedAt,
	)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrNotFound
	}
	return err
}

func (s *PostgresMetadataStore) GetForkReceipt(ctx context.Context, sourceID, requestKey string) (*ForkReceipt, error) {
	var raw []byte
	err := s.pool.QueryRow(ctx, `SELECT receipt FROM kt_fork_receipts WHERE source_id=$1 AND request_key=$2`, sourceID, requestKey).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var receipt ForkReceipt
	if err = json.Unmarshal(raw, &receipt); err != nil {
		return nil, err
	}
	return &receipt, nil
}

func (s *PostgresMetadataStore) CommitFork(ctx context.Context, source *SandboxRecord, children []*SandboxRecord) error {
	fork := source.PendingFork
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		for _, child := range children {
			if err := lockOwnedVolumes(ctx, tx, child.TenantID, child.volumeIDs()); err != nil {
				return err
			}
			if err := insertSandbox(ctx, tx, child); err != nil {
				return err
			}
		}
		intent := forkEventIntent(source, children)
		if _, err := tx.Exec(ctx, `INSERT INTO kt_fork_events(operation_id,tenant_id,child_ids) VALUES ($1,$2,$3)`, intent.OperationID, intent.TenantID, intent.ChildIDs); err != nil {
			return err
		}
		if fork.RequestKey != "" {
			raw, err := json.Marshal(fork.ForkReceipt)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, `INSERT INTO kt_fork_receipts VALUES ($1,$2,$3)`, source.SandboxID, fork.RequestKey, raw); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE kt_snapshots SET superseded=TRUE WHERE snapshot_id=$1 AND kind=$2`, fork.SnapshotID, string(protocol.SnapshotKindLiveFork)); err != nil {
			return err
		}
		updated := *source
		updated.PendingFork = nil
		return updateSandbox(ctx, tx, &updated)
	})
}

// NodeActivating reads the placement committed before the worker RPC. The
// replenishment leader may be on a different replica from the request.
func (s *PostgresMetadataStore) NodeActivating(ctx context.Context, nodeID string) (bool, error) {
	var active bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (
  SELECT 1 FROM kt_sandboxes WHERE state IN ($2, $3) AND payload_json->'pendingPlacement'->'slot'->>'nodeId' = $1
 ) OR EXISTS (
  SELECT 1 FROM kt_templates WHERE build IS NOT NULL AND phase='Starting' AND build->'slot'->>'nodeId' = $1
 )`, nodeID, SandboxStateCreating, SandboxStateResuming).Scan(&active)
	return active, err
}

func (s *PostgresMetadataStore) ListSandboxesToSweep(ctx context.Context) ([]SandboxRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT payload_json FROM kt_sandboxes WHERE state IN ($1,$2,$4,$5,$6) OR (state=$3 AND (coalesce(payload_json->>'currentSlotId','') <> '' OR payload_json ? 'pendingFork')) OR (state=$7 AND (coalesce(payload_json->>'currentSlotId','') <> '' OR payload_json ? 'pendingPlacement'))`, string(SandboxStateRunning), string(SandboxStateSuspending), string(SandboxStateSuspended), string(SandboxStateCreating), string(SandboxStateResuming), string(SandboxStateDeleting), string(SandboxStateFailed))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SandboxRecord
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var sbx SandboxRecord
		if err := json.Unmarshal(raw, &sbx); err == nil {
			out = append(out, sbx)
		}
	}
	return out, rows.Err()
}

const deleteSandboxSQL = `WITH deleted AS (
		DELETE FROM kt_sandboxes WHERE sandbox_id=$1 RETURNING sandbox_id, payload_json->>'tenantId' AS owner
	) INSERT INTO kt_sandbox_delete_receipts (sandbox_id, tenant_id, expires_at)
	SELECT sandbox_id, COALESCE(NULLIF(owner,''),'local'), now() + $2 * interval '1 second' FROM deleted
	ON CONFLICT (sandbox_id, tenant_id) DO UPDATE SET expires_at = EXCLUDED.expires_at`

func (s *PostgresMetadataStore) DeleteSandbox(ctx context.Context, sandboxID string) error {
	_, err := s.pool.Exec(ctx, deleteSandboxSQL, sandboxID, int64(SandboxDeleteReceiptTTL/time.Second))
	return err
}

func (s *PostgresMetadataStore) DeleteSandboxWithEvent(ctx context.Context, id string, event WebhookEvent) (bool, error) {
	var queued bool
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var tenant string
		err := tx.QueryRow(ctx, deleteSandboxSQL+" RETURNING tenant_id", id, int64(SandboxDeleteReceiptTTL/time.Second)).Scan(&tenant)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		queued, err = enqueueWebhook(ctx, tx, tenant, event)
		return err
	})
	return queued && err == nil, err
}

func (s *PostgresMetadataStore) HasSandboxDeleteReceipt(ctx context.Context, id, tenant string) (bool, error) {
	var found bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM kt_sandbox_delete_receipts
		WHERE sandbox_id=$1 AND tenant_id=$2 AND expires_at > now())`, id, ownerID(tenant)).Scan(&found)
	return found, err
}

func (s *PostgresMetadataStore) PruneSandboxDeleteReceipts(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM kt_sandbox_delete_receipts WHERE expires_at <= now()`)
	return err
}

func (s *PostgresMetadataStore) CreateVolume(ctx context.Context, volume *VolumeRecord) error {
	event, err := volume.prepareCreation()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(volume)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO kt_volumes (volume_id, tenant_id, payload_json, updated_at, storage_id) VALUES ($1,$2,$3,$4,$5)`, volume.VolumeID, volume.TenantID, raw, volume.UpdatedAt, volume.StorageID)
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return ErrVolumeExists
		}
		if err != nil {
			return err
		}
		_, err = enqueueWebhook(ctx, tx, ownerID(volume.TenantID), event)
		return err
	})
}

func (s *PostgresMetadataStore) GetVolume(ctx context.Context, volumeID string) (*VolumeRecord, error) {
	var raw []byte
	var owner, storageID string
	err := s.pool.QueryRow(ctx, `SELECT tenant_id, payload_json, storage_id FROM kt_volumes WHERE volume_id=$1`, volumeID).Scan(&owner, &raw, &storageID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var volume VolumeRecord
	if err := json.Unmarshal(raw, &volume); err != nil {
		return nil, err
	}
	volume.TenantID, volume.StorageID = owner, storageID
	return &volume, nil
}

func (s *PostgresMetadataStore) ListVolumes(ctx context.Context) ([]VolumeRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT tenant_id, payload_json, storage_id FROM kt_volumes ORDER BY updated_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []VolumeRecord
	for rows.Next() {
		var raw []byte
		var owner, storageID string
		if err := rows.Scan(&owner, &raw, &storageID); err != nil {
			return nil, err
		}
		var volume VolumeRecord
		if err := json.Unmarshal(raw, &volume); err != nil {
			return nil, err
		}
		volume.TenantID, volume.StorageID = owner, storageID
		out = append(out, volume)
	}
	return out, rows.Err()
}

func (s *PostgresMetadataStore) DeleteVolume(ctx context.Context, v *VolumeRecord) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Match the generation observed by the authenticated request, including for
		// legacy volumes. A delayed delete cannot remove a newly created volume.
		var id string
		err := tx.QueryRow(ctx, `SELECT volume_id FROM kt_volumes
			WHERE volume_id=$1 AND tenant_id=$2 AND storage_id=$3 FOR UPDATE`, v.VolumeID, v.TenantID, v.StorageID).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		var attached bool
		err = tx.QueryRow(ctx, `WITH mounts AS (SELECT jsonb_build_array(jsonb_build_object('volumeId', $1::text)) AS ref)
			SELECT EXISTS (SELECT 1 FROM kt_sandboxes, mounts WHERE state <> $2 AND (
				payload_json->'volumes' @> ref OR payload_json->'pendingFork'->'children' @> jsonb_build_array(jsonb_build_object('volumes', ref))
			))`, id, string(SandboxStateTerminated)).Scan(&attached)
		if err != nil {
			return err
		}
		if attached {
			return ErrTransitionLocked
		}
		if _, err := tx.Exec(ctx, `DELETE FROM kt_volumes WHERE volume_id=$1`, id); err != nil {
			return err
		}
		event, err := v.deletionEvent()
		if err != nil {
			return err
		}
		_, err = enqueueWebhook(ctx, tx, ownerID(v.TenantID), event)
		return err
	})
}

func (s *PostgresMetadataStore) CreateWebhook(ctx context.Context, webhook *WebhookRecord) error {
	now := time.Now().UTC()
	if webhook.CreatedAt.IsZero() {
		webhook.CreatedAt = now
	}
	webhook.UpdatedAt = now
	events, err := json.Marshal(webhook.Events)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `INSERT INTO kt_webhooks (webhook_id, tenant_id, url, events_json, secret, created_at, updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7)`, webhook.WebhookID, webhook.TenantID, webhook.URL, events, webhook.Secret, webhook.CreatedAt, webhook.UpdatedAt)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ErrTransitionLocked
	}
	return err
}

func (s *PostgresMetadataStore) GetWebhook(ctx context.Context, webhookID string) (*WebhookRecord, error) {
	var webhook WebhookRecord
	var events []byte
	err := s.pool.QueryRow(ctx, `SELECT webhook_id, tenant_id, url, events_json, secret, created_at, updated_at FROM kt_webhooks WHERE webhook_id=$1`, webhookID).Scan(&webhook.WebhookID, &webhook.TenantID, &webhook.URL, &events, &webhook.Secret, &webhook.CreatedAt, &webhook.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(events, &webhook.Events); err != nil {
		return nil, err
	}
	return &webhook, nil
}

func (s *PostgresMetadataStore) ListWebhooks(ctx context.Context) ([]WebhookRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT webhook_id, tenant_id, url, events_json, secret, created_at, updated_at FROM kt_webhooks ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WebhookRecord
	for rows.Next() {
		var webhook WebhookRecord
		var events []byte
		if err := rows.Scan(&webhook.WebhookID, &webhook.TenantID, &webhook.URL, &events, &webhook.Secret, &webhook.CreatedAt, &webhook.UpdatedAt); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(events, &webhook.Events); err != nil {
			return nil, err
		}
		out = append(out, webhook)
	}
	return out, rows.Err()
}

func (s *PostgresMetadataStore) DeleteWebhook(ctx context.Context, webhookID string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM kt_webhooks WHERE webhook_id=$1`, webhookID)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrNotFound
	}
	return err
}
