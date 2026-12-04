package apiserver

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
)

type measuredForkStore struct {
	store.MetadataStore
	started chan struct{}
	release chan struct{}
	mu      sync.Mutex
	active  int
	peak    int
}

func (m *measuredForkStore) TryLeader(ctx context.Context, key string) (func(), bool, error) {
	if !strings.HasPrefix(key, "sandbox/limit-child-") {
		return m.MetadataStore.TryLeader(ctx, key)
	}
	m.mu.Lock()
	m.active++
	m.peak = max(m.active, m.peak)
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.active--
		m.mu.Unlock()
	}()
	m.started <- struct{}{}
	select {
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case <-m.release:
		return m.MetadataStore.TryLeader(ctx, key)
	}
}

func TestForkLimitPreservesAcceptedWorkAndBoundsConcurrentReplays(t *testing.T) {
	ctx := t.Context()
	meta := &measuredForkStore{MetadataStore: store.NewMemoryMetadataStore(), started: make(chan struct{}, 6), release: make(chan struct{})}
	original := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog(), MaxForkChildren: 3})
	defer original.Close()
	replacement := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog(), MaxForkChildren: 1, ForkParallelism: 2})
	defer replacement.Close()
	requests := make(map[string]ForkSandboxRequest)
	for _, label := range []string{"one", "two"} {
		src := &store.SandboxRecord{SandboxID: "limit-parent-" + label, State: store.SandboxStateSuspended, ActiveSnapshotID: "base-" + label}
		if err := meta.CreateSandbox(ctx, src); err != nil {
			t.Fatal(err)
		}
		if err := meta.CreateSnapshot(ctx, &store.SnapshotRecord{SnapshotID: src.ActiveSnapshotID}); err != nil {
			t.Fatal(err)
		}
		req := ForkSandboxRequest{Count: 3, RequestKey: "original"}
		for _, suffix := range []string{"a", "b", "c"} {
			req.Children = append(req.Children, store.ForkChildConfig{SandboxID: "limit-child-" + label + suffix})
		}
		requests[src.SandboxID] = req
		_, err := replacement.ForkSandboxWithResults(ctx, src.SandboxID, req)
		problem := lifecycleErrorProblem(err)
		if problem.status != http.StatusUnprocessableEntity || problem.body.Message != "a new fork may create at most 1 children" {
			t.Fatal("missing configured fork limit", err)
		}
		current, err := meta.GetSandbox(ctx, src.SandboxID)
		if err != nil || current.PendingFork != nil {
			t.Fatal("size rejection left an intent", err)
		}
		r, err := original.prepareFork(ctx, src.SandboxID, &req, "")
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range r.ChildIDs {
			sb, err := meta.GetSandbox(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			sb.State = store.SandboxStateSuspended
			if err := meta.SaveSandbox(ctx, sb); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := replacement.forkWorkers.Acquire(ctx, 2); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	_, err := replacement.ForkSandboxWithResults(short, "limit-parent-one", requests["limit-parent-one"])
	cancel()
	replacement.forkWorkers.Release(2)
	if !errors.Is(err, context.DeadlineExceeded) || meta.peak != 0 {
		t.Fatal("canceled fork consumed a worker or acknowledged success", err)
	}
	if intents, err := meta.ListForkEventIntents(ctx); err != nil || len(intents) != 2 {
		t.Fatal("cancellation consumed a completion", err)
	}

	finished := make(chan error, len(requests))
	for id, req := range requests {
		go func() {
			rows, err := replacement.ForkSandboxWithResults(ctx, id, req)
			if err == nil && len(rows) != len(req.Children) {
				err = errors.New("wrong replay size")
			}
			for i, row := range rows {
				if row.Err != nil || row.ChildID != req.Children[i].SandboxID {
					err = errors.New("reordered or failed replay")
				}
			}
			finished <- err
		}()
	}
	for range 2 {
		select {
		case <-meta.started:
		case <-time.After(2 * time.Second):
			close(meta.release)
			t.Fatal("workers did not start")
		}
	}
	close(meta.release)
	for range requests {
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
	}
	if meta.peak != 2 {
		t.Fatalf("concurrent branch workers reached %d", meta.peak)
	}
}
