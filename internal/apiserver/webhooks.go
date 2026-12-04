package apiserver

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
)

type CreateWebhookRequest struct {
	URL    string   `json:"url"`
	Events []string `json:"events,omitempty"`
	Secret string   `json:"secret,omitempty"`
}

type webhookResponse struct {
	WebhookID string    `json:"webhookId"`
	URL       string    `json:"url"`
	Events    []string  `json:"events,omitempty"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
	Secret    string    `json:"secret,omitempty"`
}

func publicWebhook(record *store.WebhookRecord, includeSecret bool) webhookResponse {
	response := webhookResponse{WebhookID: record.WebhookID, URL: record.URL, Events: append([]string(nil), record.Events...), CreatedAt: record.CreatedAt, UpdatedAt: record.UpdatedAt}
	if includeSecret {
		response.Secret = record.Secret
	}
	return response
}

func (s *Server) webhook(ctx context.Context, webhookID string) (*store.WebhookRecord, error) {
	record, err := s.cfg.Meta.GetWebhook(ctx, webhookID)
	if err == nil && !visible(ctx, record.TenantID) {
		return nil, errOtherTenant
	}
	return record, err
}

func (s *Server) handleWebhooks(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		all, err := s.cfg.Meta.ListWebhooks(r.Context())
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		out := make([]webhookResponse, 0, len(all))
		for i := range all {
			if visible(r.Context(), all[i].TenantID) {
				out = append(out, publicWebhook(&all[i], false))
			}
		}
		writeJSON(w, http.StatusOK, out)
	case http.MethodPost:
		var req CreateWebhookRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			writeProblem(w, r, invalidJSON, err)
			return
		}
		parsed, err := url.Parse(req.URL)
		if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Host == "" {
			writeProblem(w, r, invalidJSON, fmt.Errorf("webhook URL must be an absolute HTTP or HTTPS URL"))
			return
		}
		events := normalizeWebhookEvents(req.Events)
		if len(events) == 0 {
			writeProblem(w, r, invalidJSON, fmt.Errorf("webhook events cannot be empty"))
			return
		}
		if req.Secret == "" {
			req.Secret = "whsec_" + randHex(24)
		}
		record := &store.WebhookRecord{TenantID: tenantID(r.Context()), WebhookID: "wh-" + randHex(10), URL: req.URL, Events: events, Secret: req.Secret}
		if err := s.cfg.Meta.CreateWebhook(r.Context(), record); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusCreated, publicWebhook(record, true))
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}

func normalizeWebhookEvents(events []string) []string {
	seen := make(map[string]struct{}, len(events))
	out := make([]string, 0, len(events))
	for _, event := range events {
		event = strings.TrimSpace(event)
		if event == "" {
			continue
		}
		if _, ok := seen[event]; ok {
			continue
		}
		seen[event] = struct{}{}
		out = append(out, event)
		if len(out) == 32 {
			break
		}
	}
	if len(out) == 0 {
		return []string{"*"}
	}
	return out
}

func (s *Server) handleWebhookByID(w http.ResponseWriter, r *http.Request) {
	id := strings.Trim(strings.TrimPrefix(r.URL.Path, "/v1/webhooks/"), "/")
	if id == "" {
		writeProblem(w, r, resourceNotFound, nil)
		return
	}
	record, err := s.webhook(r.Context(), id)
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, publicWebhook(record, false))
	case http.MethodDelete:
		if err := s.cfg.Meta.DeleteWebhook(r.Context(), id); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}

type webhookEvent struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	CreatedAt time.Time `json:"createdAt"`
	Data      any       `json:"data"`
}

func encodeWebhookEvent(eventType string, data any) (store.WebhookEvent, error) {
	event := webhookEvent{ID: "evt-" + randHex(12), Type: eventType, CreatedAt: time.Now().UTC(), Data: data}
	payload, err := json.Marshal(event)
	return store.WebhookEvent{ID: event.ID, Type: event.Type, Payload: payload}, err
}

func (s *Server) emitWebhookEvent(ctx context.Context, tenant, eventType string, data any) {
	event, err := encodeWebhookEvent(eventType, data)
	if err != nil {
		log.Printf("encode webhook event %s: %v", event.ID, err)
		return
	}
	// A client disconnect after the lifecycle write must not cancel enqueue.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	added, err := s.cfg.Meta.EnqueueWebhookEvent(ctx, tenant, event.ID, event.Type, event.Payload)
	if err != nil {
		log.Printf("enqueue webhook event %s: %v", event.ID, err)
		return
	}
	if added {
		s.wakeWebhookWorker()
	}
}

func (s *Server) wakeWebhookWorker() {
	select {
	case s.webhookWake <- struct{}{}:
	default:
	}
}

func (s *Server) runWebhookWorker(ctx context.Context) {
	for ctx.Err() == nil {
		d, err := s.cfg.Meta.ClaimWebhookDelivery(ctx, 30*time.Second)
		if err == nil && d != nil {
			delivered := s.deliverWebhook(ctx, d)
			if ctx.Err() != nil {
				return // The lease will expire on a replacement worker.
			}
			var delay time.Duration
			if !delivered {
				if d.Failures < 2 {
					delay = (100 * time.Millisecond) << d.Failures
				} else {
					log.Printf("webhook %s exhausted retries for event %s", d.WebhookID, d.EventID)
				}
			}
			err = s.cfg.Meta.SettleWebhookDelivery(ctx, d, delay)
			if err == nil {
				continue
			}
		}
		if err != nil && ctx.Err() == nil {
			log.Printf("webhook queue worker: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-s.webhookWake:
		case <-time.After(time.Second):
		}
	}
}

func (s *Server) deliverWebhook(ctx context.Context, d *store.WebhookDelivery) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.URL, bytes.NewReader(d.Payload))
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(d.Secret))
	_, _ = mac.Write(d.Payload)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Kontinue-Event", "lifecycle")
	req.Header.Set("X-Kontinue-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	resp, err := s.webhookClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}
