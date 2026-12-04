package apiserver

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestPlacementExcludesWorkersWithoutCarrierEgress(t *testing.T) {
	ctx := t.Context()
	catalog := store.NewMemoryRuntimeCatalog()
	register := func(id string, protected bool) {
		t.Helper()
		if err := catalog.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: id, CarrierEgress: protected}, time.Minute); err != nil {
			t.Fatal(err)
		}
		if err := catalog.RegisterIdleSlot(ctx, protocol.CarrierSlot{SlotID: id, NodeID: id, Tier: protocol.DefaultCarrierTier}); err != nil {
			t.Fatal(err)
		}
	}
	engine := NewPlacementEngine(catalog, nil)
	req := PlacementRequest{LifecycleID: "pending", RequireEgressPolicy: true, OriginNodeID: "old"}
	register("old", false)
	if _, err := engine.SelectAndClaimSlot(ctx, req); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
		t.Fatalf("unqualified worker accepted: %v", err)
	}
	register("updated", true)
	d, err := engine.SelectAndClaimSlot(ctx, req)
	if err != nil || d.Node.NodeID != "updated" {
		t.Fatalf("placement after upgrade: %v %v", d, err)
	}
}

func TestSnapshotEgressPersistsThroughCreateAndUnqualifiedPlacement(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := t.Context()
		catalog := store.NewMemoryRuntimeCatalog()
		server := NewServer(ServerConfig{Meta: meta, Catalog: catalog})
		defer server.Close()
		id := "eg-" + randHex(7)
		policy := &protocol.EgressPolicy{Allow: []protocol.EgressRule{{CIDR: "192.0.2.0/24", Protocol: "tcp", Ports: []uint16{80, 443}}}}
		capture := &store.SnapshotRecord{SnapshotID: id, SourceExecutionID: 7, TenantID: localTenant, Kind: protocol.SnapshotKindPersistent, BaseImage: "image", EgressPolicy: policy.Clone()}
		if err := meta.CreateSnapshot(ctx, capture); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteSnapshot(ctx, id) })
		capture.EgressPolicy.Allow[0].Ports[0] = 7
		stored, err := meta.GetSnapshot(ctx, id)
		if err != nil || !reflect.DeepEqual(publicSnapshot(stored).EgressPolicy, policy) {
			t.Fatalf("stored policy changed: %v", err)
		}
		if err := catalog.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: "unprotected"}, time.Minute); err != nil {
			t.Fatal(err)
		}
		if err := catalog.RegisterIdleSlot(ctx, protocol.CarrierSlot{SlotID: "slot", NodeID: "unprotected", Tier: protocol.DefaultCarrierTier}); err != nil {
			t.Fatal(err)
		}
		requested := &protocol.EgressPolicy{Allow: []protocol.EgressRule{{CIDR: "0.0.0.0/0", Protocol: "tcp", Ports: []uint16{22, 443}}}}
		_, err = server.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: id, SnapshotID: id, EgressPolicy: requested})
		if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
			t.Fatalf("unqualified worker: %v", err)
		}
		t.Cleanup(func() { _ = meta.DeleteSandbox(ctx, id) })
		want := policy.Clone()
		want.Allow[0].Ports = []uint16{443}
		sb, err := meta.GetSandbox(ctx, id)
		if err != nil || sb.ExecutionID != 7 || sb.PendingPlacement != nil || sb.State != store.SandboxStateCreating || !reflect.DeepEqual(publicSandbox(sb).EgressPolicy, want) {
			t.Fatalf("pending sandbox lost its effective policy: %v", err)
		}
		offline := &protocol.EgressPolicy{Allow: []protocol.EgressRule{}}
		capture.SnapshotID = id + "-offline"
		capture.EgressPolicy = offline
		if err := meta.CreateSnapshot(ctx, capture); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteSnapshot(ctx, id+"-offline") })
		reloaded, err := meta.GetSnapshot(ctx, id+"-offline")
		if err != nil || !reflect.DeepEqual(reloaded.EgressPolicy, offline) {
			t.Fatal("deny-all became an absent policy", err)
		}
	})
}

func TestInvalidSandboxEgressLeavesNoCreateIntent(t *testing.T) {
	meta := store.NewMemoryMetadataStore()
	server := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
	defer server.Close()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/sandboxes", strings.NewReader(`{"sandboxId":"bad","egressPolicy":{"allow":[],"typo":true}}`))
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid_egress_policy") {
		t.Fatalf("invalid policy response %d %s", rec.Code, rec.Body.String())
	}
	if _, err := meta.GetSandbox(t.Context(), "bad"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("invalid policy left a sandbox: %v", err)
	}
}

func TestSandboxCreateAndForkRejectMisspelledPolicyFields(t *testing.T) {
	server := NewServer(ServerConfig{Meta: store.NewMemoryMetadataStore(), Catalog: store.NewMemoryRuntimeCatalog()})
	defer server.Close()
	for path, body := range map[string]string{
		"/v1/sandboxes":             `{"egress_policy":{"allow":[]}}`,
		"/v1/sandboxes/source/fork": `{"children":[{"egressPolicy":{"allow":[]}},{"egress_policy":{"allow":[]}}]}`,
	} {
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s returned %d", path, rec.Code)
		}
	}
}
