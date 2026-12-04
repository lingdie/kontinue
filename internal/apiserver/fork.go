package apiserver

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
)

const (
	DefaultMaxForkChildren = 64
	DefaultForkParallelism = 8
)

type forkLimitError int

func (limit forkLimitError) Error() string {
	return fmt.Sprintf("a new fork may create at most %d children", int(limit))
}

type forkChildResult struct {
	ChildID string
	Sandbox *store.SandboxRecord
	Err     error
}

// ForkSandbox persists the capture and branch identities before contacting a node.
func (s *Server) ForkSandbox(ctx context.Context, sourceID string, req ForkSandboxRequest) (_ []*store.SandboxRecord, retErr error) {
	results, err := s.ForkSandboxWithResults(ctx, sourceID, req)
	if err != nil {
		return nil, err
	}
	children := make([]*store.SandboxRecord, 0, len(results))
	for _, result := range results {
		if result.Err != nil {
			return nil, result.Err
		}
		children = append(children, result.Sandbox)
	}
	return children, nil
}

func (s *Server) ForkSandboxWithResults(ctx context.Context, sourceID string, req ForkSandboxRequest) (_ []forkChildResult, retErr error) {
	if req.Count < 0 {
		return nil, errInvalidForkOptions
	}
	if len(req.Children) > 0 {
		if req.Count > 0 && req.Count != len(req.Children) {
			return nil, fmt.Errorf("fork count must match children length: %w", errInvalidForkOptions)
		}
		req.Count = len(req.Children)
	} else if req.Count == 0 {
		req.Count = 1
	}
	for _, child := range req.Children {
		if err := validateForkChildConfig(sourceID, child); err != nil {
			return nil, err
		}
	}
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "apiserver.fork_sandbox", attribute.String(telemetry.AttrSandboxID, sourceID), attribute.Int("fork.count", req.Count))
	defer func() { telemetry.EndSpan(span, retErr) }()
	receipt, err := s.prepareFork(ctx, sourceID, &req, "")
	if err != nil {
		return nil, err
	}
	results := make([]forkChildResult, len(receipt.ChildIDs))
	var workers sync.WaitGroup
	for i, id := range receipt.ChildIDs {
		// Acquire before spawning so concurrent requests also share the bound.
		if err := s.forkWorkers.Acquire(ctx, 1); err != nil {
			break
		}
		workers.Go(func() {
			defer s.forkWorkers.Release(1)
			child, err := s.activateForkChild(ctx, id, receipt.OperationID)
			results[i] = forkChildResult{ChildID: id, Sandbox: child, Err: err}
		})
	}
	workers.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err // The reconciler still owns the committed branch identities.
	}
	if err := s.finishForkEvent(ctx, receipt.OperationID, results); err != nil {
		return nil, err
	}
	return results, nil
}

func (s *Server) activateForkChild(ctx context.Context, id, operationID string) (*store.SandboxRecord, error) {
	lock, err := s.lockActivation(ctx, id)
	if err != nil {
		return nil, err
	}
	defer lock.close()
	child, err := s.sandbox(ctx, id)
	if err != nil {
		return nil, err
	}
	if child.ForkOperationID != operationID {
		return nil, store.ErrStaleExecutionFence
	}
	if child.State == store.SandboxStateCreating {
		return s.advanceActivation(ctx, child, lock)
	}
	return s.replaySandbox(ctx, child)
}

func (s *Server) finishForkEvent(ctx context.Context, operationID string, results []forkChildResult) error {
	err := s.cfg.Meta.FinishForkEvent(ctx, operationID, func() (store.WebhookEvent, error) {
		_, data := forkResponse(results, publicSandbox)
		return store.NewWebhookEvent("sandbox.forked", data)
	})
	if err == nil {
		s.wakeWebhookWorker()
	}
	return err
}

func (s *Server) reconcileForkEvents(ctx context.Context) {
	intents, err := s.cfg.Meta.ListForkEventIntents(ctx)
	if err != nil {
		log.Printf("list pending fork events: %v", err)
		return
	}
	for _, intent := range intents {
		if err := s.recoverForkEvent(ctx, intent); err != nil {
			log.Printf("recover fork event %q: %v", intent.OperationID, err)
		}
	}
}

// Activation recovery already processes CREATING children. Inspect their
// committed outcome and only publish records belonging to the original fork.
func (s *Server) recoverForkEvent(ctx context.Context, intent store.ForkEventIntent) error {
	ctx = context.WithValue(ctx, principalKey{}, principal{tenant: intent.TenantID})
	results := make([]forkChildResult, len(intent.ChildIDs))
	for i, id := range intent.ChildIDs {
		child, err := s.sandbox(ctx, id)
		switch {
		case errors.Is(err, store.ErrNotFound), errors.Is(err, errOtherTenant):
			err = store.ErrNotFound
		case err != nil:
			return err
		case child.ForkOperationID != intent.OperationID:
			err = store.ErrStaleExecutionFence
		case child.State == store.SandboxStateCreating:
			return nil
		case child.State == store.SandboxStateRunning:
			route, lookupErr := s.cfg.Catalog.GetRoute(ctx, id)
			if errors.Is(lookupErr, store.ErrNotFound) {
				return nil
			}
			if lookupErr != nil {
				return lookupErr
			}
			if !matchesRunningRoute(route, child) {
				return nil
			}
		}
		result := forkChildResult{ChildID: id, Err: err}
		if err == nil {
			result.Sandbox = child
		}
		results[i] = result
	}
	return s.finishForkEvent(ctx, intent.OperationID, results)
}

// A sweeper supplies only the observed operation ID. It cannot start a new fork.
func (s *Server) prepareFork(ctx context.Context, sourceID string, req *ForkSandboxRequest, observedID string) (*store.ForkReceipt, error) {
	unlock, err := s.lockExecution(ctx, sourceID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	src, err := s.sandbox(ctx, sourceID)
	if err != nil {
		return nil, err
	}
	fork := src.PendingFork
	if req == nil {
		if fork == nil || fork.OperationID != observedID {
			return nil, store.ErrStaleExecutionFence
		}
	} else {
		raw, err := json.Marshal(req)
		if err != nil {
			return nil, err
		}
		digest := fmt.Sprintf("%x", sha256.Sum256(raw))
		key := ""
		if req.RequestKey != "" {
			key = fmt.Sprintf("%x", sha256.Sum256([]byte(req.RequestKey)))
			receipt, err := s.cfg.Meta.GetForkReceipt(ctx, sourceID, key)
			if err == nil {
				if receipt.RequestHash != digest {
					return nil, fmt.Errorf("idempotency key already used with different fork options: %w", store.ErrTransitionLocked)
				}
				return receipt, nil
			}
			if !errors.Is(err, store.ErrNotFound) {
				return nil, err
			}
		}
		if fork != nil && (fork.RequestKey != key || fork.RequestHash != digest) {
			return nil, store.ErrTransitionLocked
		}
		if fork == nil {
			// An earlier release or a previous configuration may already have
			// accepted a larger fork. Existing operations retain their identities.
			if req.Count > s.cfg.MaxForkChildren {
				return nil, forkLimitError(s.cfg.MaxForkChildren)
			}
			if src.PendingPersistentSnapshotID != "" {
				return nil, store.ErrTransitionLocked
			}
			snapshotID := src.ActiveSnapshotID
			switch src.State {
			case store.SandboxStateRunning:
				snapshotID = "snap-fork-" + randHex(12)
			case store.SandboxStateSuspended:
				if snapshotID == "" {
					return nil, store.ErrNotFound
				}
			default:
				return nil, store.ErrTransitionLocked
			}
			fork = &store.PendingFork{ForkReceipt: store.ForkReceipt{OperationID: randHex(12), RequestHash: digest}, RequestKey: key, SnapshotID: snapshotID, EnvVars: req.EnvVars, Children: append([]store.ForkChildConfig(nil), req.Children...)}
			requestedNames := make([]string, 0, len(req.Children))
			seen := make(map[string]bool, len(req.Children))
			for i := 0; i < req.Count; i++ {
				childID := ""
				if i < len(req.Children) {
					childID = req.Children[i].SandboxID
					// Save any requested refinement before capture so retries use the
					// same policy and invalid requests leave no pending fork.
					if req.Children[i].EgressPolicy != nil {
						policy, err := protocol.RestrictEgress(src.EgressPolicy, req.Children[i].EgressPolicy)
						if err != nil {
							return nil, err
						}
						fork.Children[i].EgressPolicy = policy
					}
				}
				if childID == "" {
					childID = fmt.Sprintf("%s-fork-%d-%s", sourceID, i+1, randHex(8))
				} else {
					requestedNames = append(requestedNames, childID)
				}
				if seen[childID] {
					return nil, fmt.Errorf("duplicate fork child sandbox id: %w", errInvalidForkOptions)
				}
				seen[childID] = true
				fork.ChildIDs = append(fork.ChildIDs, childID)
			}
			if len(requestedNames) > 0 {
				taken, err := s.cfg.Meta.SandboxNamesTaken(ctx, requestedNames)
				if err != nil {
					return nil, err
				}
				if taken {
					return nil, store.ErrSandboxExists
				}
			}
			src.PendingFork = fork
			if err := s.cfg.Meta.SaveSandbox(ctx, src); err != nil {
				return nil, err
			}
		}
	}
	var snapshot *store.SnapshotRecord
	if src.State == store.SandboxStateRunning {
		snapshot, err = s.capturedSnapshot(ctx, fork.SnapshotID, src.TenantID, src.SandboxID, src.BootstrapToken, protocol.SnapshotKindLiveFork)
	} else {
		snapshot, err = s.cfg.Meta.GetSnapshot(ctx, fork.SnapshotID)
	}
	if errors.Is(err, store.ErrNotFound) && src.State == store.SandboxStateRunning {
		route, err := s.routeForExecution(ctx, src)
		if err != nil {
			return nil, err
		}
		snapshot, err = s.captureSandbox(ctx, src, route, fork.SnapshotID, protocol.SnapshotKindLiveFork, checkpointCaptureIfMissing)
		if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	children := make([]*store.SandboxRecord, 0, len(fork.ChildIDs))
	for i, id := range fork.ChildIDs {
		var config store.ForkChildConfig
		if i < len(fork.Children) {
			config = fork.Children[i]
		}
		env := make(map[string]string, len(src.EnvVars)+len(fork.EnvVars)+len(config.EnvVars))
		maps.Copy(env, src.EnvVars)
		maps.Copy(env, fork.EnvVars)
		maps.Copy(env, config.EnvVars)
		metadata := maps.Clone(src.Metadata)
		if metadata == nil && len(config.Metadata) > 0 {
			metadata = make(map[string]string, len(config.Metadata))
		}
		maps.Copy(metadata, config.Metadata)
		idleTimeout := src.IdleTimeoutSeconds
		if config.IdleTimeoutSeconds != nil {
			idleTimeout = *config.IdleTimeoutSeconds
		}
		cpuMillis := src.CPUMillis
		if config.CPUMillis != nil {
			cpuMillis = *config.CPUMillis
		}
		memoryBytes := src.MemoryBytes
		if config.MemoryBytes != nil {
			memoryBytes = *config.MemoryBytes
		}
		volumes := slices.Clone(src.Volumes)
		if config.Volumes != nil {
			volumes = slices.Clone(config.Volumes)
		}
		policy := src.EgressPolicy
		if config.EgressPolicy != nil {
			policy = config.EgressPolicy
		}
		children = append(children, &store.SandboxRecord{EgressPolicy: policy.Clone(),
			TenantID: src.TenantID, SandboxID: id, ForkOperationID: fork.OperationID, TemplateID: src.TemplateID, BaseImage: src.BaseImage, Tier: src.Tier,
			State: store.SandboxStateCreating, ExecutionID: src.ExecutionID + 1, LifecycleID: "life-" + randHex(6),
			OriginNodeID: snapshot.OriginNodeID, ActiveSnapshotID: snapshot.SnapshotID, BootstrapToken: snapshot.BootstrapToken,
			AccessToken: "kt_fork_" + randHex(16), EnvVars: env, CPUMillis: cpuMillis, MemoryBytes: memoryBytes,
			IdleTimeoutSeconds: idleTimeout, AllowFilesystemOnlyFallback: src.AllowFilesystemOnlyFallback,
			Metadata: metadata,
			Volumes:  volumes,
		})
	}
	if err := s.cfg.Meta.CommitFork(ctx, src, children); err != nil {
		if errors.Is(err, store.ErrSandboxExists) {
			if cancelErr := s.cfg.Meta.CancelConflictingFork(ctx, src.SandboxID, fork.OperationID); cancelErr != nil {
				return nil, cancelErr
			}
		}
		return nil, err
	}
	return &fork.ForkReceipt, nil
}

func validateForkChildConfig(sourceID string, child store.ForkChildConfig) error {
	if child.SandboxID != "" && !validForkSandboxID(child.SandboxID, sourceID) {
		return fmt.Errorf("invalid fork child sandbox id %q: %w", child.SandboxID, errInvalidForkOptions)
	}
	if child.IdleTimeoutSeconds != nil && *child.IdleTimeoutSeconds < 0 {
		return fmt.Errorf("fork child idle timeout cannot be negative: %w", errInvalidForkOptions)
	}
	if child.CPUMillis != nil && *child.CPUMillis < 0 {
		return fmt.Errorf("fork child cpu millis cannot be negative: %w", errInvalidForkOptions)
	}
	if child.MemoryBytes != nil && *child.MemoryBytes < 0 {
		return fmt.Errorf("fork child memory bytes cannot be negative: %w", errInvalidForkOptions)
	}
	for _, volume := range child.Volumes {
		if !volume.Valid() {
			return errInvalidVolumeMount
		}
	}
	return nil
}

func validForkSandboxID(id, sourceID string) bool {
	return id != sourceID && len(id) <= 128 && strings.TrimSpace(id) == id && id != "." && id != ".." && !strings.ContainsAny(id, "/\\")
}
