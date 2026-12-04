package recovery

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"lukechampine.com/blake3"
)

type fixture struct {
	meta *store.MemoryMetadataStore
	cas  *storage.LocalFSBackend
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	cas, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return fixture{store.NewMemoryMetadataStore(), cas}
}

func digest(s string) string { return fmt.Sprintf("%x", blake3.Sum256([]byte(s))) }

func (f fixture) put(t *testing.T, key, value string) {
	t.Helper()
	if err := f.cas.PutBlob(t.Context(), key, strings.NewReader(value), int64(len(value))); err != nil {
		t.Fatal(err)
	}
}

// The second page reuses the first page's key. The last partial page is zero.
func (f fixture) snapshot(t *testing.T, id string) *protocol.SnapshotManifest {
	t.Helper()
	hash := digest("page")
	mf := &protocol.SnapshotManifest{
		SchemaVersion: 1, SnapshotID: id, Kind: protocol.SnapshotKindSessionSuspend, BaseImage: "test",
		IncludeMemory: true, ChunkSize: 4, PagesImgTotalSize: 10,
		DirtyMemoryBytes: 8, DirtyChunkCount: 2, ZeroChunkCount: 1,
		CheckpointImgHash: digest("core"), CheckpointImgSize: 4, PagesMetaImgHash: digest("meta"), PagesMetaImgSize: 4,
		BootstrapToken: "fixture-private", Fingerprint: protocol.CompatibilityFingerprint{Architecture: "amd64", CPUProfileHash: "cpu", RunscVersion: "runsc version build"},
		Chunks: []protocol.ChunkRef{
			{Length: 4, Blake3Hash: hash},
			{Index: 1, Offset: 4, Length: 4, Blake3Hash: hash},
			{Index: 2, Offset: 8, Length: 2, ZeroChunk: true},
		},
	}
	manifestDigest, err := mf.CheckpointDigest()
	if err != nil {
		t.Fatal(err)
	}
	rec := &store.SnapshotRecord{ManifestDigest: manifestDigest, SnapshotID: id, Kind: mf.Kind, BaseImage: mf.BaseImage, BootstrapToken: mf.BootstrapToken, Fingerprint: mf.Fingerprint,
		TotalMemoryBytes: 10, DirtyMemoryBytes: 8, DirtyChunks: 2}
	if err := f.meta.CreateSnapshot(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	if _, err := f.cas.PutManifest(t.Context(), id, mf); err != nil {
		t.Fatal(err)
	}
	f.put(t, storage.ChunkKey(hash), "page")
	f.put(t, storage.ArtifactKey(id, protocol.GVisorCheckpointImg), "core")
	f.put(t, storage.ArtifactKey(id, protocol.GVisorPagesMetaImg), "meta")
	return mf
}

func TestVerifySharedPageObjectsAndFilesystem(t *testing.T) {
	f := newFixture(t)
	f.snapshot(t, "a")
	f.snapshot(t, "b")
	layer := &protocol.SnapshotManifest{SchemaVersion: 1, Kind: protocol.SnapshotKindPersistent,
		SnapshotID: "fs", Fingerprint: protocol.CompatibilityFingerprint{Architecture: "arm64"}, RootfsUpperTarHash: digest("layer"), RootfsUpperTarSize: 5}
	manifestDigest, err := layer.CheckpointDigest()
	if err != nil {
		t.Fatal(err)
	}
	if err := f.meta.CreateSnapshot(t.Context(), &store.SnapshotRecord{ManifestDigest: manifestDigest, SnapshotID: "fs", Kind: layer.Kind, Fingerprint: layer.Fingerprint}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.cas.PutManifest(t.Context(), "fs", layer); err != nil {
		t.Fatal(err)
	}
	f.put(t, storage.ArtifactKey("fs", protocol.RootfsUpperTar), "layer")
	got, err := VerifySnapshots(t.Context(), f.meta, f.cas, 2)
	if err != nil || got != (Verification{Snapshots: 3, Objects: 6, Bytes: 25}) {
		t.Fatalf("verified %+v, %v", got, err)
	}
}

func TestVerifyRejectsFilesystemArchitectureMismatch(t *testing.T) {
	f := newFixture(t)
	fp := protocol.CompatibilityFingerprint{Architecture: "amd64"}
	if err := f.meta.CreateSnapshot(t.Context(), &store.SnapshotRecord{SnapshotID: "fs", Fingerprint: fp}); err != nil {
		t.Fatal(err)
	}
	fp.Architecture = "arm64"
	mf := &protocol.SnapshotManifest{SchemaVersion: 1, SnapshotID: "fs", Fingerprint: fp, RootfsUpperTarHash: digest("layer"), RootfsUpperTarSize: 5}
	if _, err := f.cas.PutManifest(t.Context(), mf.SnapshotID, mf); err != nil {
		t.Fatal(err)
	}
	f.put(t, storage.ArtifactKey(mf.SnapshotID, protocol.RootfsUpperTar), "layer")
	if _, err := VerifySnapshots(t.Context(), f.meta, f.cas, 1); err == nil || !strings.Contains(err.Error(), "architectures") {
		t.Fatalf("incompatible rootfs backup passed verification: %v", err)
	}
}

func TestCorruptRestoredObjects(t *testing.T) {
	for _, tc := range []struct{ name, key, value string }{
		{"short core", storage.ArtifactKey("a", protocol.GVisorCheckpointImg), "cor"},
		{"long metadata", storage.ArtifactKey("a", protocol.GVisorPagesMetaImg), "metaa"},
		{"same size page", storage.ChunkKey(digest("page")), "PAGE"},
		{"missing page", storage.ChunkKey(digest("page")), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.snapshot(t, "a")
			if tc.value == "" {
				if err := f.cas.DeleteBlob(t.Context(), tc.key); err != nil {
					t.Fatal(err)
				}
			} else {
				f.put(t, tc.key, tc.value)
			}
			if _, err := VerifySnapshots(t.Context(), f.meta, f.cas, 4); err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("expected error identifying failed object, got %v", err)
			}
		})
	}
}

func TestInvalidRestoredManifests(t *testing.T) {
	for name, change := range map[string]func(*protocol.SnapshotManifest){
		"missing CPU":      func(m *protocol.SnapshotManifest) { m.Fingerprint.CPUProfileHash = "" },
		"other runtime":    func(m *protocol.SnapshotManifest) { m.Fingerprint.RunscVersion = "runsc version different" },
		"schema":           func(m *protocol.SnapshotManifest) { m.SchemaVersion++ },
		"metadata":         func(m *protocol.SnapshotManifest) { m.BootstrapToken = "untrusted-private" },
		"offset":           func(m *protocol.SnapshotManifest) { m.Chunks[1].Offset-- },
		"index":            func(m *protocol.SnapshotManifest) { m.Chunks[1].Index++ },
		"length":           func(m *protocol.SnapshotManifest) { m.Chunks[0].Length++ },
		"incomplete":       func(m *protocol.SnapshotManifest) { m.Chunks = m.Chunks[:2] },
		"hash":             func(m *protocol.SnapshotManifest) { m.Chunks[0].Blake3Hash = strings.Repeat("/", 64) },
		"ambiguous zero":   func(m *protocol.SnapshotManifest) { m.Chunks[0].ZeroChunk = true },
		"incorrect count":  func(m *protocol.SnapshotManifest) { m.Chunks[1].ReusedFromParent = true },
		"missing artifact": func(m *protocol.SnapshotManifest) { m.CheckpointImgHash = "" },
		"memory flag":      func(m *protocol.SnapshotManifest) { m.IncludeMemory = false },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			mf := f.snapshot(t, "a")
			change(mf)
			if _, err := f.cas.PutManifest(t.Context(), "a", mf); err != nil {
				t.Fatal(err)
			}
			if _, err := VerifySnapshots(t.Context(), f.meta, f.cas, 2); err == nil || strings.Contains(err.Error(), "private") {
				t.Fatal("invalid manifest must fail without disclosing credentials")
			}
		})
	}
}

func TestVerificationCancellation(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := VerifySnapshots(ctx, f.meta, f.cas, 1)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
}
