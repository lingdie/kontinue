package p2p

import (
	"strings"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRejectInvalidObjectNamesBeforeStorage(t *testing.T) {
	server := NewServer(nil)
	if _, err := server.GetManifest(t.Context(), &protocol.GetManifestRequest{SnapshotID: ""}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty snapshot ID: %v", err)
	}
	for _, hash := range []string{"", "partial", strings.Repeat("G", 64)} {
		if _, err := server.GetChunk(t.Context(), &protocol.GetChunkRequest{Blake3Hash: hash}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("invalid chunk request: %v", err)
		}
		batch := &protocol.StreamChunksRequest{Blake3Hashes: []string{strings.Repeat("a", 64), hash}}
		if err := server.StreamChunks(batch, nil); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("invalid batch: %v", err)
		}
	}
}
