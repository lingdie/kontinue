package apiserver

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

type busyDrain struct {
	store.RuntimeCatalog
	calls int
	busy  int
}

func (c *busyDrain) DrainRoute(context.Context, protocol.RouteRecord, string) error {
	c.calls++
	if c.calls <= c.busy {
		return store.ErrTransitionLocked
	}
	return store.ErrStaleExecutionFence
}

func TestDeleteTransientContention(t *testing.T) {
	for _, mode := range []string{"lock", "admission", "persistent", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			m := store.NewMemoryMetadataStore()
			c := &busyDrain{RuntimeCatalog: store.NewMemoryRuntimeCatalog(), busy: 2}
			s := NewServer(ServerConfig{Meta: m, Catalog: c})
			defer s.Close()
			b := &store.SandboxRecord{TenantID: "owner", SandboxID: "box", LifecycleID: "life", State: store.SandboxStateDeleting}
			var want error
			switch mode {
			case "lock", "cancel":
				release, _, _ := m.TryLeader(ctx, "sandbox/box")
				if mode == "cancel" {
					defer release()
					cancel()
					want = context.Canceled
				} else {
					time.AfterFunc(260*time.Millisecond, release)
				}
			case "admission", "persistent":
				b.CurrentSlotID = "slot"
				want = store.ErrStaleExecutionFence
				if mode == "persistent" {
					c.busy = 1000
					want = store.ErrTransitionLocked
				}
			}
			if err := m.CreateSandbox(ctx, b); err != nil {
				t.Fatal(err)
			}
			if err := s.DeleteSandbox(ctx, "box"); !errors.Is(err, want) {
				t.Fatalf("got %v want %v", err, want)
			}
			if mode == "admission" && c.calls != 3 {
				t.Fatal(c.calls)
			}
		})
	}
}

func TestBusyDeleteDoesNotDiscloseSandbox(t *testing.T) {
	m := store.NewMemoryMetadataStore()
	s := NewServer(ServerConfig{Meta: m, Catalog: store.NewMemoryRuntimeCatalog()})
	defer s.Close()
	ctx := t.Context()
	if err := m.CreateSandbox(ctx, &store.SandboxRecord{SandboxID: "box", TenantID: "owner", LifecycleID: "one", AccessToken: "valid"}); err != nil {
		t.Fatal(err)
	}
	release, _, _ := m.TryLeader(ctx, "sandbox/box")
	defer release()
	for p, want := range map[principal]error{{tenant: "other"}: errOtherTenant, {sandboxID: "box", token: "bad"}: errCredential} {
		if err := s.DeleteSandbox(context.WithValue(ctx, principalKey{}, p), "box"); !errors.Is(err, want) {
			t.Errorf("unexpected error %v", err)
		}
	}
}

type replacementMeta struct {
	store.MetadataStore
	reads int
}

func (m *replacementMeta) GetSandbox(ctx context.Context, id string) (*store.SandboxRecord, error) {
	b, err := m.MetadataStore.GetSandbox(ctx, id)
	m.reads++
	if err == nil && m.reads > 1 {
		b.LifecycleID = "replacement"
	}
	return b, err
}

func TestDeleteJoinFencesReplacement(t *testing.T) {
	ctx := t.Context()
	m := &replacementMeta{MetadataStore: store.NewMemoryMetadataStore()}
	s := NewServer(ServerConfig{Meta: m, Catalog: store.NewMemoryRuntimeCatalog()})
	defer s.Close()
	if err := m.CreateSandbox(ctx, &store.SandboxRecord{TenantID: "owner", SandboxID: "box", LifecycleID: "first", State: store.SandboxStateDeleting}); err != nil {
		t.Fatal(err)
	}
	release, _, _ := m.TryLeader(ctx, "sandbox/box")
	defer release()
	if err := s.DeleteSandbox(ctx, "box"); !errors.Is(err, store.ErrStaleExecutionFence) {
		t.Fatalf("got %v", err)
	}
}

// Hold the first local owner before lock acquisition. The follower must
// independently authorize and pin its generation while the owner is blocked.
type pausedDeleteMeta struct {
	store.MetadataStore
	attempts atomic.Int32
	entered  chan struct{}
	observed chan struct{}
	replace  atomic.Bool
}

func (m *pausedDeleteMeta) TryLeader(ctx context.Context, key string) (func(), bool, error) {
	if key == "sandbox/box" && m.attempts.Add(1) == 1 {
		close(m.entered)
		<-ctx.Done()
		return nil, false, ctx.Err()
	}
	return m.MetadataStore.TryLeader(ctx, key)
}

func (m *pausedDeleteMeta) GetSandbox(ctx context.Context, id string) (*store.SandboxRecord, error) {
	b, err := m.MetadataStore.GetSandbox(ctx, id)
	if err == nil && m.replace.Load() {
		b.LifecycleID = "replacement"
	}
	select {
	case m.observed <- struct{}{}:
	default:
	}
	return b, err
}

func TestLocalDeleteFollowers(t *testing.T) {
	for _, mode := range []string{"retry", "replacement", "tenant", "token", "cancel", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			m := &pausedDeleteMeta{MetadataStore: store.NewMemoryMetadataStore(), entered: make(chan struct{}), observed: make(chan struct{}, 1)}
			s := NewServer(ServerConfig{Meta: m, Catalog: store.NewMemoryRuntimeCatalog()})
			defer s.Close()
			if err := m.CreateSandbox(t.Context(), &store.SandboxRecord{SandboxID: "box", LifecycleID: "life", TenantID: "owner", AccessToken: "valid", State: store.SandboxStateDeleting}); err != nil {
				t.Fatal(err)
			}
			owner, stop := context.WithCancel(t.Context())
			defer stop()
			first := make(chan error, 1)
			go func() { first <- s.DeleteSandbox(owner, "box") }()
			<-m.entered
			p := principal{tenant: "owner"}
			var want error
			switch mode {
			case "tenant":
				p.tenant = "wrong"
				want = errOtherTenant
			case "token":
				p = principal{sandboxID: "box", token: "wrong"}
				want = errCredential
			case "replacement":
				want = store.ErrStaleExecutionFence
			case "cancel":
				want = context.Canceled
			case "deadline":
				want = context.DeadlineExceeded
			}
			timeout := time.Second
			if mode == "deadline" {
				timeout = 50 * time.Millisecond
			}
			follower, cancel := context.WithTimeout(context.WithValue(t.Context(), principalKey{}, p), timeout)
			defer cancel()
			second := make(chan error, 1)
			go func() { second <- s.DeleteSandbox(follower, "box") }()
			<-m.observed
			switch mode {
			case "replacement":
				m.replace.Store(true)
				stop()
			case "retry":
				stop()
			case "cancel":
				cancel()
			}
			if err := <-second; !errors.Is(err, want) {
				t.Errorf("got %v want %v", err, want)
			}
			stop()
			if err := <-first; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			attempts := int32(1)
			if mode == "retry" {
				attempts++
			}
			if got := m.attempts.Load(); got != attempts {
				t.Fatalf("lock attempts %d want %d", got, attempts)
			}
		})
	}
}

// Pause the owner before publishing Deleting. The follower must observe
// Running, then survive the original acquisition deadline while the same
// generation is waiting for its deletion receipt.
type delayedDeleteMeta struct {
	store.MetadataStore
	saving, observed chan struct{}
}

func (m *delayedDeleteMeta) SaveSandbox(ctx context.Context, b *store.SandboxRecord) error {
	close(m.saving)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-m.observed:
	}
	if err := m.MetadataStore.SaveSandbox(ctx, b); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(320 * time.Millisecond):
		return nil
	}
}

func (m *delayedDeleteMeta) GetSandbox(ctx context.Context, id string) (*store.SandboxRecord, error) {
	b, err := m.MetadataStore.GetSandbox(ctx, id)
	select {
	case <-m.saving:
		if err == nil && b.State == store.SandboxStateRunning {
			select {
			case m.observed <- struct{}{}:
			default:
			}
		}
	default:
	}
	return b, err
}

func TestLocalFollowerSeesDeletingAfterJoining(t *testing.T) {
	m := &delayedDeleteMeta{MetadataStore: store.NewMemoryMetadataStore(), saving: make(chan struct{}), observed: make(chan struct{}, 1)}
	s := NewServer(ServerConfig{Meta: m, Catalog: store.NewMemoryRuntimeCatalog()})
	defer s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := m.CreateSandbox(ctx, &store.SandboxRecord{SandboxID: "box", TenantID: "owner", LifecycleID: "life", State: store.SandboxStateRunning}); err != nil {
		t.Fatal(err)
	}
	first := make(chan error, 1)
	go func() { first <- s.DeleteSandbox(ctx, "box") }()
	select {
	case <-m.saving:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := s.DeleteSandbox(ctx, "box"); err != nil {
		t.Error(err)
	}
	if err := <-first; err != nil {
		t.Error(err)
	}
}

type countedDeleteStore struct {
	store.MetadataStore
	locks, reads atomic.Int32
}

func (m *countedDeleteStore) TryLeader(ctx context.Context, key string) (func(), bool, error) {
	m.locks.Add(1)
	return m.MetadataStore.TryLeader(ctx, key)
}

func (m *countedDeleteStore) GetSandbox(ctx context.Context, id string) (*store.SandboxRecord, error) {
	m.reads.Add(1)
	return m.MetadataStore.GetSandbox(ctx, id)
}

func TestDeleteHeldLockBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		m := &countedDeleteStore{MetadataStore: store.NewMemoryMetadataStore()}
		s := NewServer(ServerConfig{Meta: m, Catalog: store.NewMemoryRuntimeCatalog()})
		defer s.Close()
		if err := m.CreateSandbox(ctx, &store.SandboxRecord{SandboxID: "box", LifecycleID: "life", TenantID: "owner", State: store.SandboxStateRunning}); err != nil {
			t.Fatal(err)
		}
		unlock, ok, err := m.MetadataStore.TryLeader(ctx, "sandbox/box")
		if err != nil || !ok {
			t.Fatalf("hold lock: %v", err)
		}
		defer unlock()
		const callers = 32
		results := make(chan error, callers)
		for range callers {
			go func() { results <- s.DeleteSandbox(ctx, "box") }()
		}
		for range callers {
			if err := <-results; !errors.Is(err, store.ErrTransitionLocked) {
				t.Fatalf("expected lock conflict, got %v", err)
			}
		}
		// One retry sequence plus an independent observation on entry
		// and after completion for each waiting caller.
		if m.locks.Load() > 8 || m.reads.Load() > 8+2*(callers-1) {
			t.Fatalf("repeated contention: %d locks, %d reads", m.locks.Load(), m.reads.Load())
		}
	})
}

func TestDeleteFollowerRetryScope(t *testing.T) {
	for _, mode := range []string{"later", "cancel", "new-generation", "owner-error"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := &countedDeleteStore{MetadataStore: store.NewMemoryMetadataStore()}
				s := NewServer(ServerConfig{Meta: m, Catalog: store.NewMemoryRuntimeCatalog()})
				defer s.Close()
				if err := m.CreateSandbox(t.Context(), &store.SandboxRecord{SandboxID: "box", LifecycleID: "life", TenantID: "owner", State: store.SandboxStateCreating}); err != nil {
					t.Fatal(err)
				}
				flight := &deleteFlight{done: make(chan struct{}), life: "life"}
				s.deletes.Store("box", flight)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				result := make(chan error, 1)
				start := time.Now()
				go func() { result <- s.DeleteSandbox(ctx, "box") }()
				synctest.Wait()
				if mode != "owner-error" {
					flight.retryAt = start.Add(40 * time.Millisecond)
				}
				if mode == "new-generation" {
					flight.life = "old"
				}
				s.deletes.Delete("box")
				close(flight.done)
				synctest.Wait()
				var want error
				var elapsed time.Duration
				switch mode {
				case "cancel":
					cancel()
					want = context.Canceled
				case "later":
					elapsed = 40 * time.Millisecond
				}
				if err := <-result; !errors.Is(err, want) || time.Since(start) != elapsed {
					t.Fatalf("retry got %v after %v, want %v after %v", err, time.Since(start), want, elapsed)
				}
			})
		})
	}
}
