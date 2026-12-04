package arena

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

func TestLocalPageHintsIgnoreCacheCollisionsAndDamagedAdvice(t *testing.T) {
	m, err := NewManager(ManagerConfig{L2CASDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	mf := &protocol.SnapshotManifest{SnapshotID: "example"}
	digest, err := mf.CheckpointDigest()
	if err != nil {
		t.Fatal(err)
	}
	m.savePageHints(&pageHints{Digest: digest, Order: []uint32{2, 0}})
	if got := m.loadPageHints(t.Context(), mf); !slices.Equal(got, []uint32{2, 0}) {
		t.Fatalf("local prefetch order %v", got)
	}
	// A different manifest can map to the same local cache slot.
	next := digest[:2] + strings.Repeat("0", 62)
	m.savePageHints(&pageHints{Digest: next, Order: []uint32{1}})
	if got := m.loadPageHints(t.Context(), mf); len(got) != 0 {
		t.Fatalf("loaded another manifest's hints: %v", got)
	}
	if err := os.WriteFile(m.hintPath(digest), bytes.Repeat([]byte("x"), maxHintBytes+1), 0600); err != nil {
		t.Fatal(err)
	}
	if got := m.loadPageHints(t.Context(), mf); len(got) != 0 {
		t.Fatal("loaded an oversized cache entry")
	}
}

// Requires a host where an unprivileged FUSE mount or a privileged test container is available.
func TestIndependentPagerReleaseSharesHintsWithoutRepublishing(t *testing.T) {
	if os.Getenv("KONTINUE_TEST_FUSE") != "1" || os.Getenv("KONTINUE_TEST_REDIS") == "" {
		t.Skip("set KONTINUE_TEST_FUSE=1 and KONTINUE_TEST_REDIS for the FUSE and Redis drill")
	}
	ctx := t.Context()
	remote, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	open := func(cfg ManagerConfig) *Manager {
		t.Helper()
		m, err := NewManager(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })
		return m
	}
	writer := open(ManagerConfig{NodeID: "origin", L2CASDir: t.TempDir(), RemoteStore: remote})
	raw := t.TempDir()
	pages := make([]byte, 3*protocol.DefaultChunkSize)
	for i := range pages {
		pages[i] = byte('a' + i/protocol.DefaultChunkSize)
	}
	for name, body := range map[string][]byte{protocol.GVisorCheckpointImg: []byte("sentry"), protocol.GVisorPagesMetaImg: {}, protocol.GVisorPagesImg: pages} {
		if err := os.WriteFile(filepath.Join(raw, name), body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	mf, _, err := writer.IngestRawCheckpoint(ctx, IngestOptions{SnapshotID: "release-hints", Kind: protocol.SnapshotKindSessionSuspend, RawCheckpointDir: raw})
	if err != nil {
		t.Fatal(err)
	}
	digest, err := mf.CheckpointDigest()
	if err != nil {
		t.Fatal(err)
	}
	cfg := ManagerConfig{NodeID: "worker", ViewsDir: t.TempDir(), L2CASDir: t.TempDir(), L1TmpfsDir: t.TempDir(), RemoteStore: remote}
	pager := open(cfg)
	socketDir, err := os.MkdirTemp("", "kt-hints-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	cfg.PageServerSocket = filepath.Join(socketDir, "pages.sock")
	lis, err := net.Listen("unix", cfg.PageServerSocket)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: pager.PageServerHandler()}
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(func() { _ = server.Close() })
	redis, err := store.OpenRedisRuntimeCatalog(os.Getenv("KONTINUE_TEST_REDIS"))
	if err != nil {
		t.Fatal(err)
	}
	defer redis.Close()
	cfg.PageHints = redis
	controller := open(cfg)
	verified, err := controller.ResolvePublishedManifest(ctx, mf.SnapshotID, digest)
	if err != nil {
		t.Fatal(err)
	}
	path, tier, _, err := controller.PrepareRestoreView(ctx, verified, "first")
	if err != nil || tier != TierL3ArenaFS {
		t.Fatalf("open FUSE view: tier=%s err=%v", tier, err)
	}
	f, err := os.Open(filepath.Join(path, protocol.GVisorPagesImg))
	if err != nil {
		t.Fatal(err)
	}
	for _, chunk := range []int64{2, 0} {
		var value [1]byte
		if _, err := f.ReadAt(value[:], chunk*protocol.DefaultChunkSize); err != nil || value[0] != 'a'+byte(chunk) {
			t.Fatalf("FUSE read for chunk %d returned %q: %v", chunk, value, err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	key := storage.ArtifactKey(mf.SnapshotID, protocol.ManifestFileName)
	if err := remote.DeleteBlob(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err := controller.ReleaseView(path); err != nil {
		t.Fatal(err)
	}
	if err := controller.ReleaseView(path); err != nil {
		t.Fatal(err)
	}
	if exists, err := remote.HasBlob(ctx, key); err != nil || exists {
		t.Fatalf("view release recreated a collected manifest: exists=%t err=%v", exists, err)
	}
	next := open(ManagerConfig{L2CASDir: t.TempDir(), PageHints: redis})
	order := next.loadPageHints(ctx, mf)
	if len(order) < 2 || order[0] != 2 || !slices.Contains(order[1:], 0) {
		t.Fatalf("cold worker received unexpected page order: %v", order)
	}
	data, err := os.ReadFile(filepath.Join(cfg.L2CASDir, key))
	var local protocol.SnapshotManifest
	if err != nil || json.Unmarshal(data, &local) != nil || local.VerifyCheckpointDigest(digest) != nil || bytes.Contains(data, []byte("hotPageIndices")) {
		t.Fatal("local capture manifest changed on release")
	}
	t.Logf("cold worker read first-touch order %v from Redis", order)
}
