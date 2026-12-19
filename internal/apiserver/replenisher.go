package apiserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

const DefaultActiveRefillLimit = 1
const DefaultIdleRefillLimit = 2

// DefaultCarrierImage is shared by the server flag and the Carrier pool.
const DefaultCarrierImage = "ghcr.io/lingdie/kontinue/carrier:dev"

type ReplenisherConfig struct {
	Pools            dynamic.NamespaceableResourceInterface
	Namespace        string
	CarrierImage     string
	RuntimeClassName string
	// Leader lets only one apiserver replica top up the pool.
	Leader         store.MetadataStore
	MinIdlePerNode int
	// AdaptiveIdleExtra caps demand-based capacity for unmatched nodes.
	AdaptiveIdleExtra int
	// ActiveRefillLimit bounds spare Pods starting across all tiers on a node with a foreground activation.
	ActiveRefillLimit int
	IdleRefillLimit   int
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
	spareSem   chan struct{}
	waiters    spareWaiters
	starting   sync.Map // node -> immutable list of recently submitted default spares
	targets    sync.Map // last reconciled target by node
	createSem  chan struct{}
	refillMu   sync.Mutex
	policies   poolPolicyCache
	refillTime telemetry.DurationHistogram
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
	if cfg.IdleRefillLimit <= 0 {
		cfg.IdleRefillLimit = DefaultIdleRefillLimit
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
		spareSem:  make(chan struct{}, 6),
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
	return carrierNodeEligible(node), nil
}

func carrierNodeEligible(node *corev1.Node) bool {
	if node.DeletionTimestamp != nil || node.Spec.Unschedulable {
		return false
	}
	toleration := carrierToleration()
	for _, taint := range node.Spec.Taints {
		if (taint.Effect == corev1.TaintEffectNoSchedule || taint.Effect == corev1.TaintEffectNoExecute) && !toleration.ToleratesTaint(&taint) {
			return false
		}
	}
	ready := false
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeDiskPressure && condition.Status == corev1.ConditionTrue {
			return false
		}
		if condition.Type == corev1.NodeReady {
			ready = condition.Status == corev1.ConditionTrue
		}
	}
	return ready
}

func carrierToleration() corev1.Toleration {
	return corev1.Toleration{
		Key:      "dedicated",
		Operator: corev1.TolerationOpEqual,
		Value:    "kontinue-sandbox",
		Effect:   corev1.TaintEffectNoSchedule,
	}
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
		// The initial placement scan can race publication. Recheck inside the
		// creation semaphore, after node eligibility and before writing intent.
		_, late, err := r.createDirectBoundPod(ctx, node.NodeID, tier, lifecycleID)
		if err != nil {
			retErr = err
			return nil, err
		}
		if late != nil {
			return late, nil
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
	slot, retErr := r.awaitReservation(waitCtx, node.NodeID, tier, lifecycleID, wait)
	if retErr == nil {
		span.SetAttributes(attribute.String(telemetry.AttrSlotID, slot.Slot.SlotID))
	}
	return slot, retErr
}

// The wait callback drops the lifecycle lock, then reacquires it and checks
// the execution fence. Only read while unlocked. A lost race rejoins the
// same wait with its original deadline and never submits another Pod.
func (r *CarrierPoolReplenisher) awaitReservation(ctx context.Context, node, tier, life string, wait placementWait) (*store.SlotReservation, error) {
	var expected string
	ready := func(ctx context.Context) error {
		var err error
		expected, err = r.waitForCarrier(ctx, node, tier, life)
		return err
	}
	for {
		var err error
		if wait == nil {
			err = ready(ctx)
		} else {
			err = wait(ctx, ready)
		}
		if err != nil {
			return nil, err
		}
		if expected == "" {
			return r.reservedCarrier(ctx, life)
		}
		// Cordon blocks a fresh claim, but cannot revoke a submitted Pod.
		available, err := r.NodeAvailable(ctx, node)
		if err != nil {
			return nil, err
		}
		if available {
			slot, err := r.catalog.ReserveColdAlternative(ctx, node, tier, life, expected)
			if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
				return slot, err
			}
		}
	}
}

func (r *CarrierPoolReplenisher) reservedCarrier(ctx context.Context, life string) (*store.SlotReservation, error) {
	slot, err := r.catalog.LookupReservation(ctx, life)
	if err == nil && slot == nil {
		return nil, store.ErrNoIdleCarrierSlot
	}
	return slot, err
}

// Read-only so cancellation or deletion can win while no lifecycle lock is held.
func (r *CarrierPoolReplenisher) waitForCarrier(ctx context.Context, nodeID, tier, life string) (expected string, retErr error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "replenisher.wait_slot_ready", attribute.String(telemetry.AttrNodeID, nodeID))
	defer func() { telemetry.EndSpan(span, retErr) }()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		slot, err := r.catalog.ExpectedColdCarrier(ctx, life)
		if err != nil || slot == "" {
			return "", err
		}
		idle, err := r.catalog.CountIdleSlots(ctx, nodeID, tier)
		if err != nil {
			return "", err
		}
		if idle > 0 {
			eligible, err := r.NodeAvailable(ctx, nodeID)
			if err != nil {
				return "", err
			}
			if eligible {
				return slot, nil
			}
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
		}
	}
}

func (r *CarrierPoolReplenisher) createDirectBoundPod(ctx context.Context, nodeID, tier, life string) (*corev1.Pod, *store.SlotReservation, error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "replenisher.create_carrier_pod",
		attribute.String(telemetry.AttrNodeID, nodeID),
	)
	var retErr error
	defer func() { telemetry.EndSpan(span, retErr) }()

	// Leave two create permits available for dedicated requests.
	if life == "" && r.spareSem != nil {
		select {
		case <-ctx.Done():
			retErr = ctx.Err()
			return nil, nil, retErr
		case r.spareSem <- struct{}{}:
			defer func() { <-r.spareSem }()
		}
	}
	if r.createSem != nil {
		select {
		case <-ctx.Done():
			retErr = ctx.Err()
			return nil, nil, retErr
		case r.createSem <- struct{}{}:
			defer func() { <-r.createSem }()
		}
	}

	available, err := r.NodeAvailable(ctx, nodeID)
	if err != nil {
		retErr = err
		return nil, nil, err
	}
	if !available {
		retErr = store.ErrNoIdleCarrierSlot
		return nil, nil, retErr
	}
	// A worker can stop reporting while policy reads, the create semaphore
	// or Kubernetes node checks are in flight. A Ready node alone cannot
	// discover a spare. Dedicated requests keep their own placement fence.
	if life == "" {
		hb, err := r.catalog.GetNodeHeartbeat(ctx, nodeID)
		if err != nil {
			retErr = fmt.Errorf("recheck Carrier worker heartbeat: %w", err)
			return nil, nil, retErr
		}
		if hb.ArenaPressure {
			return nil, nil, store.ErrNoIdleCarrierSlot
		}
	}
	if life != "" && r.cfg.AdaptiveIdleExtra > 0 && tier == protocol.DefaultCarrierTier {
		slot, err := r.catalog.ReserveIdleSlot(ctx, nodeID, tier, life)
		if err == nil {
			return nil, slot, nil
		}
		if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
			retErr = err
			return nil, nil, err
		}
	}
	pod := newCarrierPod(r.cfg.Namespace, r.cfg.CarrierImage, nodeID, tier)
	if life != "" {
		pod.Labels[protocol.LabelColdLifecycle] = life
		pod.Labels[protocol.LabelColdNetworkOnly] = "true"
		// Keep this request's capacity out of the shared idle pool while it waits.
		if err := r.catalog.ExpectColdCarrier(ctx, life, nodeID, pod.Labels[protocol.LabelCarrierTier], "slot-"+pod.Name, 45*time.Second); err != nil {
			retErr = err
			return nil, nil, err
		}
	}
	pod.Labels[protocol.LabelCarrierSubmitted] = strconv.FormatInt(time.Now().UnixMilli(), 10)
	created, err := r.kube.CoreV1().Pods(r.cfg.Namespace).Create(ctx, pod, metav1.CreateOptions{})
	if err != nil {
		retErr = err
		return nil, nil, err
	}
	span.SetAttributes(attribute.String("carrier.pod_name", created.Name))
	return created, nil, nil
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
