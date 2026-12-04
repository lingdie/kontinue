package arena

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"google.golang.org/grpc"
	"lukechampine.com/blake3"
)

type stalledPeer struct {
	protocol.NodeArenaP2PServer
	calls atomic.Int32
}

func (p *stalledPeer) GetChunk(ctx context.Context, _ *protocol.GetChunkRequest) (*protocol.GetChunkResponse, error) {
	p.calls.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestOriginUsesCurrentMembership(t *testing.T) {
	mf := &protocol.SnapshotManifest{OriginNodeID: "previous", OriginPeerAddr: "old:9090"}
	m := Manager{cfg: ManagerConfig{NodeID: "restored", LookupPeer: func(_ context.Context, id string) (*protocol.NodeHeartbeat, error) {
		if id != "previous" {
			t.Fatal(id)
		}
		return &protocol.NodeHeartbeat{NodeID: id, P2PAddr: "current:9090"}, nil
	}}}
	if got := m.originPeer(t.Context(), mf); got != "current:9090" {
		t.Fatal(got)
	}
	m.cfg.LookupPeer = func(context.Context, string) (*protocol.NodeHeartbeat, error) { return nil, errors.New("unavailable") }
	if got := m.originPeer(t.Context(), mf); got != "" {
		t.Fatalf("used historical address %q", got)
	}
}

func TestStalledPeerFallsBackToDurableStore(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	defer server.Stop()
	stalled := new(stalledPeer)
	protocol.RegisterNodeArenaP2PServer(server, stalled)
	go server.Serve(lis)
	remote, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mf := &protocol.SnapshotManifest{ChunkSize: 4, PagesImgTotalSize: 8}
	for i, body := range [][]byte{[]byte("one1"), []byte("two2")} {
		hash := fmt.Sprintf("%x", blake3.Sum256(body))
		if err := remote.PutBlob(t.Context(), storage.ChunkKey(hash), bytes.NewReader(body), 4); err != nil {
			t.Fatal(err)
		}
		mf.Chunks = append(mf.Chunks, protocol.ChunkRef{Index: uint32(i), Offset: int64(i * 4), Length: 4, Blake3Hash: hash})
	}
	reader, err := NewLazyPageReader(t.Context(), LazyReaderOptions{Manifest: mf, LocalCASDir: t.TempDir(), BackingFile: filepath.Join(t.TempDir(), "backing"), OriginPeerAddr: lis.Addr().String(), RemoteStore: remote})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	buf := make([]byte, 8)
	if n, err := reader.ReadAt(ctx, buf, 0); err != nil || n != len(buf) || string(buf) != "one1two2" {
		t.Fatalf("read %d bytes %q: %v", n, buf, err)
	}
	if n := stalled.calls.Load(); n != 1 {
		t.Fatalf("stalled peer contacted %d times", n)
	}
}
