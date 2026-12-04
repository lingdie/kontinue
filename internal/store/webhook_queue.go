package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

// WebhookBuilder projects the mutated record after its store-assigned timestamps
// are set. The store commits the write and the encoded deliveries together.
type WebhookBuilder func() (WebhookEvent, error)

func (s *PostgresMetadataStore) writeAndEnqueue(ctx context.Context, tenant string, write func(sqlExecutor) error, build WebhookBuilder) error {
	if build == nil {
		return write(s.pool)
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := write(tx); err != nil {
			return err
		}
		return enqueueBuiltWebhook(ctx, tx, tenant, build)
	})
}

func enqueueBuiltWebhook(ctx context.Context, db sqlExecutor, tenant string, build WebhookBuilder) error {
	if build == nil {
		return nil
	}
	event, err := build()
	if err != nil {
		return err
	}
	_, err = enqueueWebhook(ctx, db, ownerID(tenant), event)
	return err
}

// Call only after validating the write, immediately before changing the record
// under the same mutex. Encoding can fail without publishing either result.
func (m *MemoryMetadataStore) buildWebhookLocked(tenant string, build WebhookBuilder) error {
	if build == nil {
		return nil
	}
	event, err := build()
	if err != nil {
		return err
	}
	m.enqueueWebhookLocked(ownerID(tenant), event)
	return nil
}

// NewWebhookEvent encodes the immutable payload delivered to each subscriber.
func NewWebhookEvent(eventType string, data any) (WebhookEvent, error) {
	var id [12]byte
	rand.Read(id[:])
	event := WebhookEvent{ID: "evt-" + hex.EncodeToString(id[:]), Type: eventType}
	body := struct {
		ID        string    `json:"id"`
		Type      string    `json:"type"`
		CreatedAt time.Time `json:"createdAt"`
		Data      any       `json:"data"`
	}{event.ID, eventType, time.Now().UTC(), data}
	var err error
	event.Payload, err = json.Marshal(body)
	return event, err
}

// A subscription matches an event by exact name, namespace wildcard or "*".
func webhookSelectors(eventType string) []string {
	selectors := []string{"*", eventType}
	for i, r := range eventType {
		if r == '.' {
			selectors = append(selectors, eventType[:i]+".*")
		}
	}
	return selectors
}

const enqueueWebhookSQL = `
		INSERT INTO kt_webhook_deliveries (webhook_id, event_id, payload)
		SELECT webhook_id, $2, $3 FROM kt_webhooks
		WHERE tenant_id = $1 AND events_json ?| $4::text[] FOR KEY SHARE
		ON CONFLICT DO NOTHING`

func (s *PostgresMetadataStore) EnqueueWebhookEvent(ctx context.Context, tenant, eventID, eventType string, payload []byte) (bool, error) {
	return enqueueWebhook(ctx, s.pool, tenant, WebhookEvent{ID: eventID, Type: eventType, Payload: payload})
}

func enqueueWebhook(ctx context.Context, db sqlExecutor, tenant string, event WebhookEvent) (bool, error) {
	tag, err := db.Exec(ctx, enqueueWebhookSQL, tenant, event.ID, event.Payload, webhookSelectors(event.Type))
	return tag.RowsAffected() > 0, err
}

func (s *PostgresMetadataStore) ClaimWebhookDelivery(ctx context.Context, lease time.Duration) (*WebhookDelivery, error) {
	var d WebhookDelivery
	err := s.pool.QueryRow(ctx, `
		WITH due AS (
			SELECT webhook_id, event_id FROM kt_webhook_deliveries
			WHERE available_at <= now() ORDER BY available_at, webhook_id, event_id
			LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		UPDATE kt_webhook_deliveries d
		SET available_at = now() + $1 * interval '1 microsecond', generation = d.generation + 1
		FROM due, kt_webhooks w
		WHERE d.webhook_id = due.webhook_id AND d.event_id = due.event_id AND w.webhook_id = d.webhook_id
		RETURNING d.event_id, d.webhook_id, d.payload, d.generation, d.failures, w.url, w.secret`,
		lease.Microseconds()).Scan(&d.EventID, &d.WebhookID, &d.Payload, &d.Generation, &d.Failures, &d.URL, &d.Secret)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &d, nil
}

func (s *PostgresMetadataStore) SettleWebhookDelivery(ctx context.Context, d *WebhookDelivery, retryAfter time.Duration) error {
	if retryAfter > 0 {
		_, err := s.pool.Exec(ctx, `UPDATE kt_webhook_deliveries
			SET available_at = now() + $4 * interval '1 microsecond', failures = failures + 1, generation = generation + 1
			WHERE webhook_id=$1 AND event_id=$2 AND generation=$3`, d.WebhookID, d.EventID, d.Generation, retryAfter.Microseconds())
		return err
	}
	_, err := s.pool.Exec(ctx, `DELETE FROM kt_webhook_deliveries
		WHERE webhook_id=$1 AND event_id=$2 AND generation=$3`, d.WebhookID, d.EventID, d.Generation)
	return err
}

type queuedWebhook struct {
	delivery    WebhookDelivery
	availableAt time.Time
}

func (m *MemoryMetadataStore) EnqueueWebhookEvent(_ context.Context, tenant, eventID, eventType string, payload []byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.enqueueWebhookLocked(tenant, WebhookEvent{ID: eventID, Type: eventType, Payload: payload}), nil
}

func (m *MemoryMetadataStore) enqueueWebhookLocked(tenant string, event WebhookEvent) bool {
	added := false
	selectors := webhookSelectors(event.Type)
	now := time.Now()
	for _, hook := range m.webhooks {
		if hook.TenantID != tenant || !slices.ContainsFunc(hook.Events, func(s string) bool { return slices.Contains(selectors, s) }) {
			continue
		}
		key := [2]string{hook.WebhookID, event.ID}
		if m.deliveries[key] == nil {
			m.deliveries[key] = &queuedWebhook{availableAt: now, delivery: WebhookDelivery{
				WebhookID: hook.WebhookID, EventID: event.ID, URL: hook.URL, Secret: hook.Secret, Payload: bytes.Clone(event.Payload),
			}}
			added = true
		}
	}
	return added
}

func (m *MemoryMetadataStore) ClaimWebhookDelivery(_ context.Context, lease time.Duration) (*WebhookDelivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	var first *queuedWebhook
	for _, q := range m.deliveries {
		if !q.availableAt.After(now) && (first == nil || q.availableAt.Before(first.availableAt)) {
			first = q
		}
	}
	if first == nil {
		return nil, nil
	}
	first.availableAt = now.Add(lease)
	first.delivery.Generation++
	claimed := first.delivery
	claimed.Payload = bytes.Clone(claimed.Payload)
	return &claimed, nil
}

func (m *MemoryMetadataStore) SettleWebhookDelivery(_ context.Context, d *WebhookDelivery, retryAfter time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := [2]string{d.WebhookID, d.EventID}
	if q := m.deliveries[key]; q != nil && q.delivery.Generation == d.Generation {
		if retryAfter == 0 {
			delete(m.deliveries, key)
		} else {
			q.availableAt = time.Now().Add(retryAfter)
			q.delivery.Failures++
			q.delivery.Generation++
		}
	}
	return nil
}
