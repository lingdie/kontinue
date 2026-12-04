package apiserver

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
)

func TestWebhookDeliverySignsMatchingLifecycleEvent(t *testing.T) {
	type delivery struct {
		header  string
		payload []byte
	}
	deliveries := make(chan delivery, 1)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		deliveries <- delivery{header: r.Header.Get("X-Kontinue-Signature"), payload: payload}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer receiver.Close()

	meta := store.NewMemoryMetadataStore()
	secret := "webhook-test-secret"
	if err := meta.CreateWebhook(context.Background(), &store.WebhookRecord{
		TenantID:  localTenant,
		WebhookID: "wh-test",
		URL:       receiver.URL,
		Events:    []string{"sandbox.created"},
		Secret:    secret,
	}); err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.StartBackgroundWorkers(ctx, time.Hour)
	if err := s.enqueueWebhookEvent(ctx, localTenant, "sandbox.created", map[string]string{"sandboxId": "sbx-test"}); err != nil {
		t.Fatal(err)
	}

	select {
	case received := <-deliveries:
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write(received.payload)
		expected := "sha256=" + hex.EncodeToString(mac.Sum(nil))
		if received.header != expected {
			t.Fatalf("signature = %q, want %q", received.header, expected)
		}
		var event struct{ Type string }
		if err := json.Unmarshal(received.payload, &event); err != nil {
			t.Fatal(err)
		}
		if event.Type != "sandbox.created" {
			t.Fatalf("event type = %q", event.Type)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("webhook was not delivered")
	}
}

func TestWebhookHTTPAPIOnlyReturnsSecretOnCreate(t *testing.T) {
	s := NewServer(ServerConfig{Meta: store.NewMemoryMetadataStore(), Catalog: store.NewMemoryRuntimeCatalog()})
	server := httptest.NewServer(s.Handler())
	defer server.Close()

	body := bytes.NewBufferString(`{"url":"https://example.test/events","events":["sandbox.*"],"secret":"fixed-secret"}`)
	response, err := http.Post(server.URL+"/v1/webhooks", "application/json", body)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d", response.StatusCode)
	}
	var created webhookResponse
	if err := json.NewDecoder(response.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	if created.Secret != "fixed-secret" {
		t.Fatalf("create response did not return configured secret")
	}

	response, err = http.Get(server.URL + "/v1/webhooks/" + created.WebhookID)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var fetched webhookResponse
	if err := json.NewDecoder(response.Body).Decode(&fetched); err != nil {
		t.Fatal(err)
	}
	if fetched.Secret != "" {
		t.Fatalf("get response leaked secret %q", fetched.Secret)
	}
}

func TestForkPayloadProjectsCredentialsOnlyForCaller(t *testing.T) {
	child := &store.SandboxRecord{SandboxID: "child", AccessToken: "test-issued", BootstrapToken: "test-bootstrap"}
	for _, partial := range []bool{false, true} {
		results := []forkChildResult{{ChildID: child.SandboxID, Sandbox: child}}
		wantStatus := http.StatusCreated
		if partial {
			results = append(results, forkChildResult{ChildID: "failed", Err: errors.New("internal diagnostic")})
			wantStatus = http.StatusMultiStatus
		}
		status, event := forkResponse(results, publicSandbox)
		if status != wantStatus {
			t.Fatalf("partial=%v: status %d", partial, status)
		}
		body, err := json.Marshal(event)
		if err != nil || !bytes.Contains(body, []byte(`"sandboxId":"child"`)) {
			t.Fatalf("unexpected fork event %s, error %v", body, err)
		}
		for _, private := range []string{"accessToken", "test-issued", "test-bootstrap", "internal diagnostic"} {
			if bytes.Contains(body, []byte(private)) {
				t.Fatalf("partial=%v: fork event disclosed %s", partial, private)
			}
		}
		_, response := forkResponse(results, issueSandbox)
		body, err = json.Marshal(response)
		if err != nil || !bytes.Contains(body, []byte(`"accessToken":"test-issued"`)) || bytes.Contains(body, []byte("internal diagnostic")) {
			t.Fatalf("unexpected fork response %s, error %v", body, err)
		}
	}
}

type observedWebhookStore struct {
	store.MetadataStore
	settled chan time.Duration
}

func (m observedWebhookStore) SettleWebhookDelivery(ctx context.Context, d *store.WebhookDelivery, delay time.Duration) error {
	err := m.MetadataStore.SettleWebhookDelivery(ctx, d, delay)
	m.settled <- delay
	return err
}

func TestWebhookRetriesStopAfterThreeUnsuccessfulDeliveries(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/events" {
			t.Error("delivery followed receiver redirect")
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Redirect(w, r, "/moved", http.StatusTemporaryRedirect)
	}))
	defer receiver.Close()
	m := observedWebhookStore{MetadataStore: store.NewMemoryMetadataStore(), settled: make(chan time.Duration, 3)}
	if err := m.CreateWebhook(ctx, &store.WebhookRecord{TenantID: localTenant, WebhookID: "redirect", URL: receiver.URL + "/events", Events: []string{"*"}}); err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{Meta: m, Catalog: store.NewMemoryRuntimeCatalog()})
	if err := s.enqueueWebhookEvent(ctx, localTenant, "volume.created", map[string]string{"volumeId": "example"}); err != nil {
		t.Fatal(err)
	}
	go s.runWebhookWorker(ctx)
	for _, want := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 0} {
		select {
		case got := <-m.settled:
			if got != want {
				t.Fatalf("retry delay %v, want %v", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not settle attempt")
		}
	}
}
