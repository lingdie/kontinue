package apiserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
)

func TestForkEventRecoveryKeepsOriginalBranchIdentities(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := context.Background()
		op := "fork-" + randHex(12)
		ids := []string{op + "-one", op + "-two", op + "-three"}
		source := &store.SandboxRecord{SandboxID: op, TenantID: op, State: store.SandboxStateSuspended,
			PendingFork: &store.PendingFork{ForkReceipt: store.ForkReceipt{OperationID: op, ChildIDs: ids}}}
		if err := meta.CreateSandbox(ctx, source); err != nil {
			t.Fatal(err)
		}
		defer meta.DeleteSandbox(ctx, source.SandboxID)
		children := make([]*store.SandboxRecord, len(ids))
		for i, id := range ids {
			children[i] = &store.SandboxRecord{SandboxID: id, TenantID: op, ForkOperationID: op, State: store.SandboxStateCreating, AccessToken: "private-credential"}
			defer meta.DeleteSandbox(ctx, id)
		}
		if err := meta.CommitFork(ctx, source, children); err != nil {
			t.Fatal(err)
		}
		for _, tenant := range []string{op, op + "-other"} {
			if err := meta.CreateWebhook(ctx, &store.WebhookRecord{WebhookID: tenant, TenantID: tenant, Events: []string{"sandbox.forked"}}); err != nil {
				t.Fatal(err)
			}
			defer meta.DeleteWebhook(ctx, tenant)
		}
		injected := errors.New("failed to encode fork event")
		if err := meta.FinishForkEvent(ctx, op, func() (store.WebhookEvent, error) { return store.WebhookEvent{}, injected }); !errors.Is(err, injected) {
			t.Fatal("lost failed publication", err)
		}
		lookup := func() *store.ForkEventIntent {
			t.Helper()
			intents, err := meta.ListForkEventIntents(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, v := range intents {
				if v.OperationID == op {
					return &v
				}
			}
			return nil
		}
		intent := lookup()
		if intent == nil || !slices.Equal(intent.ChildIDs, ids) || intent.TenantID != op {
			t.Fatal("lost branch order or owner after failed completion")
		}
		srv := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
		defer srv.Close()
		if err := srv.recoverForkEvent(ctx, *intent); err != nil || lookup() == nil {
			t.Fatal("closed an incomplete fork", err)
		}
		// A parent and two child identities can disappear before a replacement API runs.
		if err := meta.DeleteSandbox(ctx, op); err != nil {
			t.Fatal(err)
		}
		for i, child := range children {
			child.State = store.SandboxStateSuspended
			if i > 0 {
				if err := meta.DeleteSandbox(ctx, child.SandboxID); err != nil {
					t.Fatal(err)
				}
				child.ForkOperationID = "different"
				if i == 2 {
					child.TenantID = op + "-other"
				}
				child.Metadata = map[string]string{"replacement": "private-metadata"}
				if err := meta.CreateSandbox(ctx, child); err != nil {
					t.Fatal(err)
				}
			} else if err := meta.SaveSandbox(ctx, child); err != nil {
				t.Fatal(err)
			}
		}
		finished := make(chan error, 2)
		for range 2 {
			go func() { finished <- srv.recoverForkEvent(ctx, *intent) }()
		}
		for range 2 {
			if err := <-finished; err != nil {
				t.Fatal(err)
			}
		}
		if lookup() != nil {
			t.Fatal("completed fork retained its publication intent")
		}
		d, err := meta.ClaimWebhookDelivery(ctx, time.Minute)
		if err != nil || d == nil || d.WebhookID != op || bytes.Contains(d.Payload, []byte("private-")) {
			t.Fatal("missing owner event or unrelated branch data exposed", err)
		}
		var event struct {
			Type string
			Data []forkChildResponse[sandboxResponse]
		}
		if err := json.Unmarshal(d.Payload, &event); err != nil || event.Type != "sandbox.forked" || len(event.Data) != 3 {
			t.Fatal("unexpected fork event shape", err)
		}
		if event.Data[0].ChildID != ids[0] || event.Data[0].Sandbox == nil || event.Data[0].Sandbox.SandboxID != ids[0] ||
			event.Data[1].ChildID != ids[1] || event.Data[1].Error != staleExecution.body.Message || event.Data[1].Sandbox != nil ||
			event.Data[2].ChildID != ids[2] || event.Data[2].Error != resourceNotFound.body.Message || event.Data[2].Sandbox != nil {
			t.Fatal("recovered partial fork did not match original identities")
		}
		if second, err := meta.ClaimWebhookDelivery(ctx, time.Minute); err != nil || second != nil {
			t.Fatal("duplicate fork delivery", err)
		}
	})
}
