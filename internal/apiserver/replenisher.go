package apiserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

const DefaultActiveRefillLimit = 2

// DefaultCarrierImage is shared by the server flag and the Carrier pool.
const DefaultCarrierImage = "ghcr.io/lingdie/kontinue/carrier:dev"

type ReplenisherConfig struct {
	Namespace        string
	CarrierImage     string
	RuntimeClassName string
	// Leader lets only one apiserver replica top up the pool.
	Leader         store.MetadataStore
	MinIdlePerNode int
	// ActiveRefillLimit bounds spare Pods starting across all tiers on a node with a foreground activation.
	ActiveRefillLimit int
	// IdleBurstBuffer is extra idle capacity above MinIdlePerNode used as the
	// asynchronous top-up target (TargetIdle = MinIdle + IdleBurstBuffer).
	IdleBurstBuffer int
	// ColdBurstExtra creates this many additional Carrier Pods on each cold
	// allocate so concurrent siblings can claim surplus warm slots.
	ColdBurstExtra int
	PollInterval   time.Duration
}

// CarrierPoolReplenisher keeps idle capacity available and provisions Carriers
// directly on compatible nodes when the pool is empty.
type CarrierPoolReplenisher struct {
	kube    kubernetes.Interface
	catalog store.RuntimeCatalog
	cfg     ReplenisherConfig
	// createSem bounds concurrent Pod creates so cold-burst storms do not stall CNI/PLEG.
	createSem chan struct{}
	refillMu  sync.Mutex
}

func NewCarrierPoolReplenisher(kube kubernetes.Interface, catalog store.RuntimeCatalog, cfg ReplenisherConfig) *CarrierPoolReplenisher {
	if cfg.Namespace == "" {
		cfg.Namespace = "default"
	}
	if cfg.CarrierImage == "" {
		cfg.CarrierImage = DefaultCarrierImage
	}
	if cfg.RuntimeClassName == "" {
		cfg.RuntimeClassName = protocol.RuntimeClassName
	}
	if cfg.MinIdlePerNode <= 0 {
		cfg.MinIdlePerNode = 4
	}
	if cfg.ActiveRefillLimit <= 0 {
		cfg.ActiveRefillLimit = DefaultActiveRefillLimit
	}
	if cfg.IdleBurstBuffer < 0 {
		cfg.IdleBurstBuffer = 0
	}
	// ColdBurstExtra defaults to 0: speculative extras help on large pools but
	// stampede Kind/CNI when every concurrent cold allocate also creates +N pods.
	if cfg.ColdBurstExtra < 0 {
		cfg.ColdBurstExtra = 0
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 5 * time.Second
	}
	return &CarrierPoolReplenisher{
		kube:      kube,
		catalog:   catalog,
		cfg:       cfg,
		createSem: make(chan struct{}, 8),
	}
}

func (r *CarrierPoolReplenisher) TargetIdlePerNode() int {
	return r.cfg.MinIdlePerNode + r.cfg.IdleBurstBuffer
}

// DeleteTaintedPod waits for the deletion to be acknowledged before callers
// discard the durable assignment that lets them retry it.
func (r *CarrierPoolReplenisher) DeleteTaintedPod(ctx context.Context, namespace, podName, podUID string) error {
	if r == nil || r.kube == nil || podName == "" || podUID == "" {
		return nil
	}
	if namespace == "" {
		namespace = r.cfg.Namespace
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pods := r.kube.CoreV1().Pods(namespace)
	uid, grace := types.UID(podUID), int64(0)
	err := pods.Delete(ctx, podName, metav1.DeleteOptions{
		GracePeriodSeconds: &grace,
		Preconditions:      &metav1.Preconditions{UID: &uid},
	})
	if err == nil || apierrors.IsNotFound(err) {
		return nil
	}
	if apierrors.IsConflict(err) {
		pod, lookupErr := pods.Get(ctx, podName, metav1.GetOptions{})
		if apierrors.IsNotFound(lookupErr) || (lookupErr == nil && pod.UID != uid) {
			return nil
		}
		if lookupErr != nil {
			return errors.Join(err, lookupErr)
		}
	}
	return err
}

func (r *CarrierPoolReplenisher) Start(ctx context.Context) {
	if r == nil || r.kube == nil {
		return
	}
	go func() {
		ticker := time.NewTicker(r.cfg.PollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				r.reconcilePoolWatermarks(ctx)
			}
		}
	}()
}

func (r *CarrierPoolReplenisher) reconcilePoolWatermarks(ctx context.Context) {
	release, ok := r.tryRefill(ctx)
	if !ok {
		return
	}
	defer release()
	nodes, err := r.catalog.ListHealthyNodes(ctx)
	if err != nil {
		return
	}
	var wg sync.WaitGroup
	nodeScans := make(chan struct{}, 16)
	for _, n := range nodes {
		idle, err := r.catalog.CountIdleSlots(ctx, n.NodeID, protocol.DefaultCarrierTier)
		if err != nil || idle >= r.TargetIdlePerNode() {
			continue
		}
		nodeScans <- struct{}{}
		wg.Go(func() {
			defer func() { <-nodeScans }()
			r.createSpares(ctx, n.NodeID, protocol.DefaultCarrierTier, r.TargetIdlePerNode()-idle, true)
		})
	}
	wg.Wait()
}

// A single writer admits speculative Pods, including extras for cold requests.
// A new leader reconstructs the in-flight count from Kubernetes.
func (r *CarrierPoolReplenisher) tryRefill(ctx context.Context) (func(), bool) {
	if !r.refillMu.TryLock() {
		return nil, false
	}
	if r.cfg.Leader == nil {
		return r.refillMu.Unlock, true
	}
	release, ok, err := r.cfg.Leader.TryLeader(ctx, protocol.LeaderReplenisher)
	if err != nil || !ok {
		r.refillMu.Unlock()
		return nil, false
	}
	return func() {
		release()
		r.refillMu.Unlock()
	}, true
}

func (r *CarrierPoolReplenisher) createSpares(ctx context.Context, node, tier string, count int, watermarks bool) {
	pods, err := r.kube.CoreV1().Pods(r.cfg.Namespace).List(ctx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + node,
		LabelSelector: protocol.LabelRole + "=" + protocol.RoleCarrierPod + ",!" + protocol.LabelColdLifecycle,
	})
	if err != nil {
		return
	}
	starting := 0
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		ready := false
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodReady {
				ready = condition.Status == corev1.ConditionTrue
				break
			}
		}
		if !ready {
			starting++
			if watermarks && pod.Labels[protocol.LabelCarrierTier] == tier {
				count--
			}
		}
	}
	for count > 0 && ctx.Err() == nil {
		// Recheck between small batches: an idle node can start serving a burst
		// while Kubernetes is accepting Pod creates from this same sweep.
		batch := min(count, r.cfg.ActiveRefillLimit)
		if r.cfg.Leader != nil {
			active, err := r.cfg.Leader.NodeActivating(ctx, node)
			if err != nil {
				return
			}
			if active {
				batch = min(batch, r.cfg.ActiveRefillLimit-starting)
			}
		}
		if batch <= 0 {
			return
		}
		var creates errgroup.Group
		for range batch {
			creates.Go(func() error {
				_, err := r.createDirectBoundPod(ctx, node, tier, "")
				return err
			})
		}
		// A node may have been cordoned, or a create may have an ambiguous
		// result. Rebuild the count from Kubernetes on the next sweep.
		if err := creates.Wait(); err != nil {
			return
		}
		starting += batch
		count -= batch
	}
}

// NodeAvailable checks the Kubernetes scheduling decision before a fresh sandbox
// claim or direct-bound Pod creation. Existing allocations can still drain.
func (r *CarrierPoolReplenisher) NodeAvailable(ctx context.Context, nodeID string) (bool, error) {
	if r.kube == nil {
		return true, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	node, err := r.kube.CoreV1().Nodes().Get(ctx, nodeID, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, status.Errorf(codes.Unavailable, "read Kubernetes worker eligibility: %v", err)
	}
	if node.DeletionTimestamp != nil || node.Spec.Unschedulable {
		return false, nil
	}
	toleration := carrierToleration()
	for _, taint := range node.Spec.Taints {
		if (taint.Effect == corev1.TaintEffectNoSchedule || taint.Effect == corev1.TaintEffectNoExecute) && !toleration.ToleratesTaint(&taint) {
			return false, nil
		}
	}
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status == corev1.ConditionTrue, nil
		}
	}
	return false, nil
}

func carrierToleration() corev1.Toleration {
	return corev1.Toleration{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "kontinue-sandbox", Effect: corev1.TaintEffectNoSchedule}
}

func (r *CarrierPoolReplenisher) PendingColdNode(ctx context.Context, tier, life string) (string, error) {
	if r.kube == nil || life == "" {
		return "", nil
	}
	slot, err := r.catalog.ExpectedColdCarrier(ctx, life)
	if err != nil || slot == "" {
		return "", err
	}
	pod, err := r.kube.CoreV1().Pods(r.cfg.Namespace).Get(ctx, strings.TrimPrefix(slot, "slot-"), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if pod.Labels[protocol.LabelRole] != protocol.RoleCarrierPod || pod.Labels[protocol.LabelColdLifecycle] != life ||
		pod.Labels[protocol.LabelCarrierTier] != tier || pod.DeletionTimestamp != nil ||
		pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return "", nil
	}
	return pod.Spec.NodeName, nil
}

func (r *CarrierPoolReplenisher) AllocateColdCarrierSlot(ctx context.Context, node protocol.NodeHeartbeat, tier, lifecycleID string, pending bool, wait placementWait) (*store.SlotReservation, error) {
	if r.kube == nil {
		return nil, store.ErrNoIdleCarrierSlot
	}
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "replenisher.allocate_cold_carrier",
		attribute.String(telemetry.AttrNodeID, node.NodeID),
		attribute.Int("carrier.cold_burst_extra", r.cfg.ColdBurstExtra),
	)
	var retErr error
	defer func() { telemetry.EndSpan(span, retErr) }()

	if !pending {
		if _, err := r.createDirectBoundPod(ctx, node.NodeID, tier, lifecycleID); err != nil {
			retErr = err
			return nil, err
		}
		if r.cfg.ColdBurstExtra > 0 {
			go func() {
				release, ok := r.tryRefill(ctx)
				if !ok {
					return
				}
				defer release()
				r.createSpares(ctx, node.NodeID, tier, r.cfg.ColdBurstExtra, false)
			}()
		}
	}

	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if wait != nil {
		for {
			if err := wait(waitCtx, func(ctx context.Context) error {
				return r.waitForCarrier(ctx, node.NodeID, tier, lifecycleID)
			}); err != nil {
				retErr = err
				return nil, err
			}
			slot, err := r.reserveReadyCarrier(waitCtx, node.NodeID, tier, lifecycleID)
			if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
				retErr = err
				return slot, err
			}
			// A shared idle slot may have been taken while we re-acquired
			// the lock. Rejoin the original wait while the Pod is expected.
			expected, err := r.catalog.ExpectedColdCarrier(waitCtx, lifecycleID)
			if err != nil {
				retErr = err
				return nil, err
			}
			if expected == "" {
				retErr = store.ErrNoIdleCarrierSlot
				return nil, retErr
			}
		}
	}
	waitCtx, waitSpan := telemetry.StartSpan(waitCtx, "kontinue-apiserver", "replenisher.wait_slot_ready",
		attribute.String(telemetry.AttrNodeID, node.NodeID),
	)
	defer func() { telemetry.EndSpan(waitSpan, retErr) }()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		slot, err := r.reserveReadyCarrier(waitCtx, node.NodeID, tier, lifecycleID)
		if err == nil {
			span.SetAttributes(attribute.String(telemetry.AttrSlotID, slot.Slot.SlotID))
			return slot, nil
		}
		if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
			retErr = err
			return nil, retErr
		}
		select {
		case <-waitCtx.Done():
			retErr = fmt.Errorf("waiting for a Carrier on %s: %w", node.NodeID, waitCtx.Err())
			return nil, retErr
		case <-ticker.C:
		}
	}
}

// Discovery reserves an expected Pod for its lifecycle even after a cordon.
// An older worker may publish a shared idle slot instead. Taking that slot is
// a fresh assignment and must consult current Kubernetes node state.
func (r *CarrierPoolReplenisher) reserveReadyCarrier(ctx context.Context, node, tier, life string) (*store.SlotReservation, error) {
	reservation, err := r.catalog.LookupReservation(ctx, life)
	if err != nil || reservation != nil {
		return reservation, err
	}
	available, err := r.hasEligibleIdleSlot(ctx, node, tier)
	if err != nil {
		return nil, err
	}
	if !available {
		return nil, store.ErrNoIdleCarrierSlot
	}
	return r.catalog.ReserveIdleSlot(ctx, node, tier, life, true)
}

func (r *CarrierPoolReplenisher) hasEligibleIdleSlot(ctx context.Context, node, tier string) (bool, error) {
	n, err := r.catalog.CountIdleSlots(ctx, node, tier)
	if err != nil || n == 0 {
		return false, err
	}
	return r.NodeAvailable(ctx, node)
}

// Read-only so cancellation or deletion can win while no lifecycle lock is held.
func (r *CarrierPoolReplenisher) waitForCarrier(ctx context.Context, nodeID, tier, life string) (retErr error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "replenisher.wait_slot_ready", attribute.String(telemetry.AttrNodeID, nodeID))
	defer func() { telemetry.EndSpan(span, retErr) }()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		slot, err := r.catalog.ExpectedColdCarrier(ctx, life)
		if err != nil || slot == "" {
			// Discovery consumes the expectation and records the reservation
			// atomically. Deletion can also clear it.
			return err
		}
		// During a rolling upgrade an older worker can publish to the idle pool.
		available, err := r.hasEligibleIdleSlot(ctx, nodeID, tier)
		if err != nil || available {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (r *CarrierPoolReplenisher) createDirectBoundPod(ctx context.Context, nodeID, tier, life string) (*corev1.Pod, error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "replenisher.create_carrier_pod",
		attribute.String(telemetry.AttrNodeID, nodeID),
	)
	var retErr error
	defer func() { telemetry.EndSpan(span, retErr) }()

	if r.createSem != nil {
		select {
		case <-ctx.Done():
			retErr = ctx.Err()
			return nil, retErr
		case r.createSem <- struct{}{}:
			defer func() { <-r.createSem }()
		}
	}

	available, err := r.NodeAvailable(ctx, nodeID)
	if err != nil {
		retErr = err
		return nil, err
	}
	if !available {
		retErr = store.ErrNoIdleCarrierSlot
		return nil, retErr
	}
	pod := newCarrierPod(r.cfg.Namespace, r.cfg.CarrierImage, nodeID, tier)
	if life != "" {
		pod.Labels[protocol.LabelColdLifecycle] = life
		pod.Labels[protocol.LabelColdNetworkOnly] = "true"
		// Keep this request's capacity out of the shared idle pool while it waits.
		if err := r.catalog.ExpectColdCarrier(ctx, life, "slot-"+pod.Name, 45*time.Second); err != nil {
			retErr = err
			return nil, err
		}
	}
	created, err := r.kube.CoreV1().Pods(r.cfg.Namespace).Create(ctx, pod, metav1.CreateOptions{})
	if err != nil {
		retErr = err
		return nil, err
	}
	span.SetAttributes(attribute.String("carrier.pod_name", created.Name))
	return created, nil
}

func newCarrierPod(namespace, image, nodeID, tier string) *corev1.Pod {
	if tier == "" {
		tier = protocol.DefaultCarrierTier
	}
	if image == "" {
		image = DefaultCarrierImage
	}
	suffixBytes := make([]byte, 4)
	_, _ = rand.Read(suffixBytes)
	name := fmt.Sprintf("kt-carrier-%s", hex.EncodeToString(suffixBytes))
	nonRoot := int64(65535)

	// Carrier Pods run kontinue-carrier (pause) on default runc to hold Kubelet podManager
	// identity and CNI eth0 NetNS at ~100KB RSS. No shell / sleep loop — image ENTRYPOINT only.
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				protocol.LabelRole:        protocol.RoleCarrierPod,
				protocol.LabelCarrierTier: tier,
			},
		},
		Spec: corev1.PodSpec{
			NodeName:                     nodeID,
			RestartPolicy:                corev1.RestartPolicyAlways,
			AutomountServiceAccountToken: boolPtr(false),
			Tolerations:                  []corev1.Toleration{carrierToleration()},
			Containers: []corev1.Container{
				{
					Name:            protocol.ContainerNameSandbox,
					Image:           image,
					ImagePullPolicy: corev1.PullIfNotPresent,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1m"),
							corev1.ResourceMemory: resource.MustParse("8Mi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("50m"),
							corev1.ResourceMemory: resource.MustParse("16Mi"),
						},
					},
					SecurityContext: &corev1.SecurityContext{
						RunAsNonRoot:             boolPtr(true),
						RunAsUser:                &nonRoot,
						RunAsGroup:               &nonRoot,
						AllowPrivilegeEscalation: boolPtr(false),
						ReadOnlyRootFilesystem:   boolPtr(true),
						Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
					},
				},
			},
		},
	}
}

func boolPtr(v bool) *bool { return &v }
