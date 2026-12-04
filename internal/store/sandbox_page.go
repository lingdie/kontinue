package store

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/jackc/pgx/v5"
)

// SandboxPageQuery uses the first unreturned ID as an inclusive cursor. An
// immutable sort key also works when that row disappears between requests.
type SandboxPageQuery struct {
	TenantID   string
	State      SandboxState
	TemplateID string
	Cursor     string
	Limit      int
}

func (q SandboxPageQuery) pageSize() int { return max(1, min(q.Limit, 1000)) }

func (s *PostgresMetadataStore) ListSandboxPage(ctx context.Context, q SandboxPageQuery) ([]SandboxRecord, string, error) {
	limit := q.pageSize()
	rows, err := s.pool.Query(ctx, `SELECT payload_json FROM kt_sandboxes
		WHERE COALESCE(NULLIF(payload_json->>'tenantId',''),'local') = $1
		AND sandbox_id COLLATE "C" >= $2 AND ($3='' OR state=$3)
		AND ($4='' OR payload_json->>'templateId'=$4)
		ORDER BY sandbox_id COLLATE "C" LIMIT $5`, ownerID(q.TenantID), q.Cursor, string(q.State), q.TemplateID, limit+1)
	if err != nil {
		return nil, "", err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (SandboxRecord, error) {
		var raw []byte
		var sb SandboxRecord
		if err := row.Scan(&raw); err != nil {
			return sb, err
		}
		err := json.Unmarshal(raw, &sb)
		return sb, err
	})
	if err != nil {
		return nil, "", err
	}
	if len(items) > limit {
		return items[:limit], items[limit].SandboxID, nil
	}
	return items, "", nil
}

func (m *MemoryMetadataStore) ListSandboxPage(_ context.Context, q SandboxPageQuery) ([]SandboxRecord, string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var ids []string
	for id, sb := range m.sandboxes {
		if ownerID(sb.TenantID) == ownerID(q.TenantID) && id >= q.Cursor &&
			(q.State == "" || sb.State == q.State) && (q.TemplateID == "" || sb.TemplateID == q.TemplateID) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	limit := q.pageSize()
	next := ""
	if len(ids) > limit {
		next = ids[limit]
		ids = ids[:limit]
	}
	items := make([]SandboxRecord, len(ids))
	for i, id := range ids {
		items[i] = cloneSandbox(m.sandboxes[id])
	}
	return items, next, nil
}
