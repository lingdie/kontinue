package hydrator

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestCancelledOfferReturnsWorkerCapacity(t *testing.T) {
	svc := NewService(ServiceConfig{NodeID: "worker", ScratchDir: t.TempDir(), ActivationConcurrency: 1})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	protocol.RegisterNodeControlServer(server, svc)
	go func() { _ = server.Serve(ln) }()
	t.Cleanup(server.Stop)
	cc, err := grpc.NewClient("passthrough:///"+ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	client := protocol.NewNodeControlClient(cc)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	first, withdraw := context.WithCancel(ctx)
	defer withdraw()
	if _, err := client.OfferActivation(first, protocol.ActivationOffer{LifecycleID: "first"}); err != nil {
		t.Fatal(err)
	}
	// Replaying an assigned job through the unary RPC uses the same lane.
	replay, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	if _, err := client.ActivateSlot(replay, &protocol.ActivateSlotRequest{}); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("replay bypassed the occupied lane: %v", err)
	}
	withdraw()
	next, err := client.OfferActivation(ctx, protocol.ActivationOffer{LifecycleID: "second"})
	if err != nil {
		t.Fatalf("losing offer retained capacity: %v", err)
	}
	if _, err := next.Activate(&protocol.ActivateSlotRequest{LifecycleID: "stale"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("mismatched assignment: %v", err)
	}
	if _, err := client.OfferActivation(ctx, protocol.ActivationOffer{LifecycleID: "third"}); err != nil {
		t.Fatalf("rejected assignment retained capacity: %v", err)
	}
}
