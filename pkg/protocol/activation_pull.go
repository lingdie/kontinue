package protocol

import (
	"context"
	"fmt"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A pending activation can be offered to several eligible workers. No slot or
// tenant credentials are sent until one worker asks for work on this stream.
type ActivationOffer struct {
	LifecycleID string `json:"lifecycleId"`
	SnapshotID  string `json:"snapshotId,omitempty"`
	Tier        string `json:"tier,omitempty"`
}

// ActivationReady names an optional slot that already has the requested guest.
type ActivationReady struct {
	LifecycleID     string `json:"lifecycleId"`
	PreferredSlotID string `json:"preferredSlotId,omitempty"`
}

type PullActivationServer interface {
	PullActivation(*ActivationOffer, grpc.ServerStream) error
}

var pullActivationStream = grpc.StreamDesc{
	StreamName: "PullActivation", ServerStreams: true, ClientStreams: true,
	Handler: func(service any, stream grpc.ServerStream) error {
		server, ok := service.(PullActivationServer)
		if !ok {
			return status.Error(codes.Unimplemented, "worker does not support activation offers")
		}
		var offer ActivationOffer
		if err := stream.RecvMsg(&offer); err != nil {
			return err
		}
		return server.PullActivation(&offer, stream)
	},
}

type ActivationPull struct {
	stream          grpc.ClientStream
	PreferredSlotID string
}

// OfferActivation returns when the worker has an available execution lane.
// The caller must cancel ctx to withdraw an unused offer or close the stream.
func (c *NodeControlClient) OfferActivation(ctx context.Context, offer ActivationOffer) (*ActivationPull, error) {
	stream, err := c.cc.NewStream(ctx, &pullActivationStream, "/kontinue.node.v1.NodeControlService/PullActivation", grpc.ForceCodec(jsonCodec{}))
	if err != nil {
		return nil, err
	}
	if err := stream.SendMsg(&offer); err != nil {
		return nil, err
	}
	var ready ActivationReady
	if err := stream.RecvMsg(&ready); err != nil {
		return nil, err
	}
	if ready.LifecycleID != offer.LifecycleID {
		return nil, fmt.Errorf("worker requested a different activation")
	}
	return &ActivationPull{stream: stream, PreferredSlotID: ready.PreferredSlotID}, nil
}

func (p *ActivationPull) Activate(req *ActivateSlotRequest) (*ActivateSlotResponse, error) {
	if err := p.stream.SendMsg(req); err != nil {
		return nil, err
	}
	if err := p.stream.CloseSend(); err != nil {
		return nil, err
	}
	var response ActivateSlotResponse
	if err := p.stream.RecvMsg(&response); err != nil {
		return nil, err
	}
	if err := p.stream.RecvMsg(&ActivateSlotResponse{}); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("worker returned more than one activation result")
		}
		return nil, err
	}
	return &response, nil
}
