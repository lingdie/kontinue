package hydrator

import (
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Admission covers Carrier checks, preparation, restore, and HeldInit.
// Native memory restores have a separate limit inside the gVisor driver.
const DefaultActivationConcurrency = 8

// Hold capacity from the request for a job through HeldInit. Cancellation of
// an unselected offer frees its lane. The handoff deadline also covers an API
// that stops making progress after receiving our request for work.
func (s *Service) PullActivation(offer *protocol.ActivationOffer, stream grpc.ServerStream) error {
	if offer.LifecycleID == "" {
		return status.Error(codes.InvalidArgument, "activation offer requires a lifecycle")
	}
	ctx := stream.Context()
	waitCtx, span := telemetry.StartSpan(ctx, "kontinued", "hydrator.wait_activation_capacity")
	err := s.activations.Acquire(waitCtx, 1)
	telemetry.EndSpan(span, err)
	if err != nil {
		return err
	}
	defer s.activations.Release(1)
	ready := protocol.ActivationReady{LifecycleID: offer.LifecycleID}
	if s.prepared != nil {
		hint, release := s.prepared.offer(offer.SnapshotID, offer.Tier)
		ready.PreferredSlotID = hint
		defer release()
	}
	if err := stream.SendMsg(&ready); err != nil {
		return err
	}
	var req protocol.ActivateSlotRequest
	received := make(chan error, 1)
	go func() { received <- stream.RecvMsg(&req) }()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case err := <-received:
		if err != nil {
			return err
		}
	case <-timer.C:
		return status.Error(codes.DeadlineExceeded, "activation handoff expired")
	case <-ctx.Done():
		return ctx.Err()
	}
	if req.LifecycleID != offer.LifecycleID || req.Slot.NodeID != s.cfg.NodeID {
		return status.Error(codes.FailedPrecondition, "activation does not match worker offer")
	}
	result, err := s.activateSlot(ctx, &req)
	if err != nil {
		return err
	}
	return stream.SendMsg(result)
}
