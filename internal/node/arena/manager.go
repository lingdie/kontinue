package arena

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/kontinue-sh/kontinue/internal/durablefs"
	"github.com/kontinue-sh/kontinue/internal/noderpc"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/singleflight"
	"lukechampine.com/blake3"
)

const (
	TierL1Tmpfs        = "L1_TMPFS"
	TierL2NVMe         = "L2_NVME"
	TierL3ArenaFS      = "L3_ARENAFS"
	TierL3Materialized = "L3_MATERIALIZED"
)

type ViewCloser interface {
	Close() error
}

type plainDirHandle struct {
	dir    string
	reader *LazyPageReader
}

func (h *plainDirHandle) Close() error {
	if h.reader != nil {
		if err := h.reader.Close(); err != nil {
			return err
		}
	}
	if h.dir != "" {
		return os.RemoveAll(h.dir)
	}
	return nil
}

func fallbackMaterializeDir(ctx context.Context, dir string, ckptBytes, metaBytes []byte, reader *LazyPageReader) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if ckptBytes != nil {
		if err := os.WriteFile(filepath.Join(dir, protocol.GVisorCheckpointImg), ckptBytes, 0o600); err != nil {
			return err
		}
	}
	if metaBytes != nil {
		if err := os.WriteFile(filepath.Join(dir, protocol.GVisorPagesMetaImg), metaBytes, 0o600); err != nil {
			return err
		}
	}
	if reader != nil {
		reader.copiedBytes.Add(int64(len(ckptBytes) + len(metaBytes)))
		if err := reader.WarmAll(ctx); err != nil {
			return err
		}
		dst := filepath.Join(dir, protocol.GVisorPagesImg)
		src := reader.sparseFile.Name()
		if filepath.Dir(src) == dir {
			// A pin is built in one private directory. Rename its backing file
			// so materialization also works with exactly four tmpfs inodes.
			return os.Rename(src, dst)
		}
		if os.Link(src, dst) != nil {
			in, err := os.Open(src)
			if err != nil {
				return err
			}
			defer in.Close()
			out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
			if err != nil {
				return err
			}
			n, copyErr := io.Copy(out, in)
			reader.copiedBytes.Add(n)
			err = errors.Join(copyErr, out.Close())
			if err != nil {
				return err
			}
		}
	}
	return nil
}

type ManagerConfig struct {
	PageHints        PageHintStore
	PageServerSocket string
	LookupPeer       func(context.Context, string) (*protocol.NodeHeartbeat, error)
	NodeRPC          *noderpc.Identity
	NodeID           string
	P2PAddr          string
	L1TmpfsDir       string
	L2CASDir         string
	ViewsDir         string
	HooksSockPath    string
	RustArenaHelper  string
	RemoteStore      storage.Backend
	Recorder         *telemetry.FlightRecorder
}

// Manager orchestrates the 3-Tier Kontinue Memory Arena (L1 tmpfs, L2 NVMe 2MiB Blake3 CAS, and L3 ArenaFS FUSE + P2P).
type Manager struct {
	cfg          ManagerConfig
	pages        *pageClient
	pageServerID string

	releases    singleflight.Group
	pinMu       sync.RWMutex
	mu          sync.RWMutex
	l1Pinned    map[string]verifiedPin
	activeViews map[string]ViewCloser

	hookSrv  *http.Server
	uploadWG sync.WaitGroup
}

func NewManager(cfg ManagerConfig) (*Manager, error) {
	if cfg.L2CASDir != "" {
		if err := durablefs.MakeRoot(cfg.L2CASDir); err != nil {
			return nil, err
		}
	}
	for _, d := range []string{cfg.L1TmpfsDir, cfg.ViewsDir} {
		if d != "" {
			if err := os.MkdirAll(d, 0o700); err != nil {
				return nil, fmt.Errorf("mkdir %s: %w", d, err)
			}
		}
	}
	m := &Manager{
		cfg:          cfg,
		pageServerID: rand.Text(),
		l1Pinned:     make(map[string]verifiedPin),
		activeViews:  make(map[string]ViewCloser),
	}
	if cfg.PageServerSocket != "" {
		m.pages = newPageClient(cfg.PageServerSocket, m.savePageHints)
	}
	if cfg.HooksSockPath != "" {
		if err := m.startHooksUnixServer(cfg.HooksSockPath); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func (m *Manager) startHooksUnixServer(sockPath string) error {
	_ = os.MkdirAll(filepath.Dir(sockPath), 0o700)
	_ = os.Remove(sockPath)
	lis, err := net.Listen("unix", sockPath)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/arena/release-view", func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			ContainerID string `json:"containerId"`
			ViewPath    string `json:"viewPath"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// gVisor reports restore complete before it has read every page. Unmounting
		// here drops the pages file while the guest can still fault the rest, so
		// the view stays until ReleaseSlot.
		w.WriteHeader(http.StatusNoContent)
	})
	if m.cfg.Recorder != nil {
		mux.HandleFunc(protocol.PathDebugTraces, m.cfg.Recorder.Handler())
	}
	m.hookSrv = &http.Server{Handler: mux}
	go func() { _ = m.hookSrv.Serve(lis) }()
	return nil
}

func (m *Manager) PinnedSnapshotIDs() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]string, 0, len(m.l1Pinned))
	for id := range m.l1Pinned {
		ids = append(ids, id)
	}
	return ids
}

func (m *Manager) LoadLocalManifest(snapshotID string) (*protocol.SnapshotManifest, error) {
	if !protocol.ValidSnapshotID(snapshotID) {
		return nil, fmt.Errorf("invalid snapshot ID")
	}
	if m.cfg.L2CASDir == "" {
		return nil, os.ErrNotExist
	}
	p := filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(snapshotID, protocol.ManifestFileName))
	raw, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	var mf protocol.SnapshotManifest
	if err := json.Unmarshal(raw, &mf); err != nil {
		return nil, err
	}
	if err := validateManifestSnapshot(&mf, snapshotID); err != nil {
		return nil, err
	}
	return &mf, nil
}

func (m *Manager) ReadLocalChunk(blake3Hash string) ([]byte, error) {
	if !protocol.ValidChunkHash(blake3Hash) {
		return nil, fmt.Errorf("invalid chunk digest")
	}
	if m.cfg.L2CASDir == "" {
		return nil, os.ErrNotExist
	}
	var readErr error
	for i, path := range localChunkPaths(m.cfg.L2CASDir, blake3Hash) {
		data, err := readPeerPage(path, blake3Hash)
		if err == nil {
			if i == 1 {
				touchCachedPage(path)
			}
			return data, nil
		}
		readErr = errors.Join(readErr, err)
	}
	return nil, readErr
}

type IngestOptions struct {
	BeforePublish    func(*protocol.SnapshotManifest, string) error
	SnapshotID       string
	Kind             protocol.SnapshotKind
	TemplateID       string
	BaseImage        string
	ParentSnapshotID string
	BootstrapToken   string
	RawCheckpointDir string
	FilesystemOnly   bool // Explicitly import a rootfs layer without a gVisor memory capture.
	KubeletTarPath   string
	PinInL1Tmpfs     bool
	TraceHotPages    bool
	Fingerprint      protocol.CompatibilityFingerprint
}

// IngestRawCheckpoint chunks a newly captured gVisor checkpoint directory via Rust kontinue-arena-helper
// (or built-in Blake3 chunker), deduplicates against ParentSnapshotID, stages Kubelet's descriptor tar,
// optionally pins Golden Templates in L1 tmpfs, and uploads dirty chunks to RemoteStore.
func (m *Manager) IngestRawCheckpoint(ctx context.Context, opts IngestOptions) (_ *protocol.SnapshotManifest, _ string, retErr error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-arena", "arena.ingest_checkpoint",
		attribute.String(telemetry.AttrSnapshotID, opts.SnapshotID),
		attribute.String("parent.snapshot_id", opts.ParentSnapshotID),
	)
	defer func() { telemetry.EndSpan(span, retErr) }()

	if !protocol.ValidSnapshotID(opts.SnapshotID) || (opts.ParentSnapshotID != "" && !protocol.ValidSnapshotID(opts.ParentSnapshotID)) {
		return nil, "", fmt.Errorf("invalid snapshot or parent ID")
	}

	m.reclaimForCapture(ctx, opts.RawCheckpointDir)
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	var parentManifest *protocol.SnapshotManifest
	if opts.ParentSnapshotID != "" {
		// The current capture contains every page. An unavailable parent
		// disables deduplication without changing the recorded lineage.
		parentManifest, _ = m.ResolveManifest(ctx, opts.ParentSnapshotID)
	}
	fpJSON, err := json.Marshal(opts.Fingerprint)
	if err != nil {
		return nil, "", err
	}
	outManifestPath := filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(opts.SnapshotID, protocol.ManifestFileName))
	var manifest *protocol.SnapshotManifest

	if m.cfg.RustArenaHelper != "" {
		if _, err := os.Stat(m.cfg.RustArenaHelper); err == nil {
			drafts, err := os.MkdirTemp(m.cfg.L2CASDir, ".chunk-diff-")
			if err != nil {
				return nil, "", err
			}
			defer os.RemoveAll(drafts)
			draftPath := filepath.Join(drafts, protocol.ManifestFileName)
			args := []string{
				"chunk-diff",
				"--snapshot-id", opts.SnapshotID,
				"--kind", string(opts.Kind),
				"--template-id", opts.TemplateID,
				"--base-image", opts.BaseImage,
				"--origin-node", m.cfg.NodeID,
				"--origin-peer", m.cfg.P2PAddr,
				"--parent-snapshot-id", opts.ParentSnapshotID,
				"--input-dir", opts.RawCheckpointDir,
				"--cas-dir", m.cfg.L2CASDir,
				"--output-manifest", draftPath,
				"--fingerprint-json", string(fpJSON),
			}
			if parentManifest != nil {
				parentPath := filepath.Join(drafts, "parent.json")
				parent := *parentManifest
				parent.BootstrapToken = ""
				raw, err := json.Marshal(&parent)
				if err != nil {
					return nil, "", err
				}
				if err := writeAtomicFile(parentPath, raw); err != nil {
					return nil, "", err
				}
				args = append(args, "--parent-manifest", parentPath)
			}
			cmd := exec.CommandContext(ctx, m.cfg.RustArenaHelper, args...)
			cmd.Env = telemetry.InjectEnv(ctx, os.Environ())
			if out, runErr := cmd.CombinedOutput(); runErr != nil {
				retErr = fmt.Errorf("kontinue-arena-helper chunk-diff failed: %w (%s)", runErr, string(out))
				return nil, "", retErr
			}
			raw, err := os.ReadFile(draftPath)
			if err != nil {
				retErr = err
				return nil, "", err
			}
			manifest = new(protocol.SnapshotManifest)
			if err := json.Unmarshal(raw, manifest); err != nil {
				retErr = err
				return nil, "", err
			}
		}
	}

	if manifest == nil {
		var err error
		manifest, err = m.chunkAndDiffGo(ctx, opts, parentManifest)
		if err != nil {
			retErr = err
			return nil, "", err
		}
	}

	capturedFP, err := json.Marshal(manifest.Fingerprint)
	if err != nil {
		return nil, "", err
	}
	if manifest.SnapshotID != opts.SnapshotID || manifest.IncludeMemory == opts.FilesystemOnly ||
		manifest.Kind != opts.Kind || manifest.ParentSnapshotID != opts.ParentSnapshotID ||
		manifest.TemplateID != opts.TemplateID || manifest.BaseImage != opts.BaseImage ||
		manifest.OriginNodeID != m.cfg.NodeID || manifest.OriginPeerAddr != m.cfg.P2PAddr ||
		!bytes.Equal(capturedFP, fpJSON) {
		return nil, "", fmt.Errorf("checkpoint provenance or restore mode differs from the request for %s", opts.SnapshotID)
	}
	// The chunker needs page data and provenance. The guest credential is
	// attached by the node and never sent through the helper command line.
	manifest.BootstrapToken = opts.BootstrapToken
	if err := manifest.ValidateCheckpoint(); err != nil {
		retErr = err
		return nil, "", err
	}
	// The journal may authorize replay immediately after BeforePublish returns.
	// Make every referenced local object recoverable before crossing that boundary.
	if err := m.confirmStagedCheckpoint(ctx, manifest); err != nil {
		return nil, "", err
	}
	manifestURI := m.checkpointManifestURI(opts.SnapshotID)
	if opts.BeforePublish != nil {
		if err := opts.BeforePublish(manifest, manifestURI); err != nil {
			retErr = err
			return nil, "", err
		}
	}
	if err := m.publishCheckpointManifest(ctx, manifest); err != nil {
		retErr = err
		return nil, "", err
	}

	span.SetAttributes(
		attribute.Int("dirty_chunks_count", int(manifest.DirtyChunkCount)),
		attribute.Int("reused_chunks_count", int(manifest.ReusedChunkCount)),
		attribute.Int64(telemetry.AttrBytes, manifest.DirtyMemoryBytes),
	)

	if opts.KubeletTarPath != "" {
		if err := writeKubeletCheckpointTar(opts.KubeletTarPath, manifest, manifestURI, outManifestPath); err != nil {
			retErr = err
			return nil, "", err
		}
	}

	if opts.PinInL1Tmpfs || opts.Kind == protocol.SnapshotKindGoldenTemplate {
		_, _ = m.PrewarmToL1Tmpfs(ctx, manifest)
	}

	return manifest, manifestURI, nil
}

// probeSkipThawHotPages faults pages through LazyPageReader in a restore-like order:
// the highest non-zero chunk first (guest stack), then the remaining pages low-to-high.
// That matches a skipThaw empty resume better than "append every non-zero chunk index".
func (m *Manager) probeSkipThawHotPages(ctx context.Context, manifest *protocol.SnapshotManifest) ([]uint32, error) {
	backing := filepath.Join(m.cfg.L2CASDir, "staging", manifest.SnapshotID+"-hotprobe.pages")
	reader, err := NewLazyPageReader(ctx, LazyReaderOptions{
		Manifest:    manifest,
		LocalCASDir: m.cfg.L2CASDir,
		BackingFile: backing,
		RemoteStore: m.cfg.RemoteStore,
		TraceAccess: true,
	})
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	_ = os.Remove(backing + ".tmp")

	order := skipThawTouchOrder(manifest.Chunks)
	buf := make([]byte, 4096)
	for _, ch := range order {
		_, _ = reader.ReadAt(ctx, buf, ch.Offset)
	}
	return reader.RecordedHotPages(), nil
}

func skipThawTouchOrder(chunks []protocol.ChunkRef) []protocol.ChunkRef {
	var nz []protocol.ChunkRef
	for _, ch := range chunks {
		if ch.ZeroChunk {
			continue
		}
		nz = append(nz, ch)
	}
	if len(nz) <= 1 {
		return nz
	}
	out := make([]protocol.ChunkRef, 0, len(nz))
	out = append(out, nz[len(nz)-1])
	out = append(out, nz[:len(nz)-1]...)
	return out
}

func (m *Manager) uploadSnapshotToRemote(ctx context.Context, mf *protocol.SnapshotManifest) (uri string, err error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-arena", "arena.upload_snapshot", attribute.String(telemetry.AttrSnapshotID, mf.SnapshotID))
	defer func() { telemetry.EndSpan(span, err) }()
	if err := forEachCheckpointBlob(ctx, mf, func(ctx context.Context, blob checkpointBlob) error {
		if blob.reused {
			return m.ensureRemoteCheckpointBlob(ctx, blob)
		}
		return m.uploadCheckpointBlob(ctx, blob)
	}); err != nil {
		return "", err
	}
	return m.cfg.RemoteStore.PutManifest(ctx, mf.SnapshotID, mf)
}

func (m *Manager) ResolveManifest(ctx context.Context, snapshotID string) (*protocol.SnapshotManifest, error) {
	return m.resolveManifest(ctx, snapshotID, "")
}

// ResolvePublishedManifest authenticates a cached or remote manifest against the capture receipt.
func (m *Manager) ResolvePublishedManifest(ctx context.Context, snapshotID, digest string) (*protocol.SnapshotManifest, error) {
	if !protocol.ValidChunkHash(digest) {
		return nil, fmt.Errorf("missing or invalid publication digest for %s", snapshotID)
	}
	return m.resolveManifest(ctx, snapshotID, digest)
}

func (m *Manager) resolveManifest(ctx context.Context, snapshotID, digest string) (*protocol.SnapshotManifest, error) {
	if !protocol.ValidSnapshotID(snapshotID) {
		return nil, fmt.Errorf("invalid snapshot ID")
	}
	local, localErr := m.LoadLocalManifest(snapshotID)
	if localErr == nil && digest != "" {
		localErr = local.VerifyCheckpointDigest(digest)
	}
	if localErr == nil {
		return local, nil
	}
	if m.cfg.RemoteStore != nil {
		mf, err := m.cfg.RemoteStore.GetManifest(ctx, snapshotID)
		if err != nil {
			return nil, err
		}
		if err := validateManifestSnapshot(mf, snapshotID); err != nil {
			return nil, err
		}
		if digest != "" {
			if err := mf.VerifyCheckpointDigest(digest); err != nil {
				return nil, err
			}
		}
		if m.cfg.L2CASDir != "" {
			if raw, err := json.Marshal(mf); err == nil {
				_ = writeAtomicFile(filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(snapshotID, protocol.ManifestFileName)), raw)
			}
		}
		return mf, nil
	}
	return nil, localErr
}

func validateManifestSnapshot(mf *protocol.SnapshotManifest, snapshotID string) error {
	if mf == nil || mf.SnapshotID != snapshotID {
		return fmt.Errorf("manifest snapshot ID mismatch: requested %q", snapshotID)
	}
	return mf.ValidatePageMap()
}

func (m *Manager) PrewarmToL1Tmpfs(ctx context.Context, mf *protocol.SnapshotManifest) (path string, err error) {
	if mf == nil || !protocol.ValidSnapshotID(mf.SnapshotID) {
		return "", errors.New("invalid prewarm manifest")
	}
	ctx, span := telemetry.StartSpan(ctx, "kontinue-arena", "arena.prewarm_l1_tmpfs",
		attribute.String(telemetry.AttrSnapshotID, mf.SnapshotID),
	)
	defer func() { telemetry.EndSpan(span, err) }()

	if m.cfg.L1TmpfsDir == "" {
		return "", errors.New("L1 pin directory is not configured")
	}
	if err := mf.ValidatePageMap(); err != nil {
		return "", err
	}
	key, err := pinPath(m.cfg.L1TmpfsDir, mf)
	if err != nil {
		return "", err
	}
	build, err := lockDirectory(ctx, m.cfg.L1TmpfsDir)
	if err != nil {
		return "", err
	}
	defer build.Close()
	tmp := filepath.Join(m.cfg.L1TmpfsDir, ".pin-building")
	// A stopped builder may have left this private directory on the host tmpfs.
	if err := os.RemoveAll(tmp); err != nil {
		return "", err
	}
	if _, err := os.Lstat(key); err == nil {
		pin, verifyErr := m.verifyPin(ctx, key, key, mf)
		if verifyErr == nil {
			m.notePin(mf.SnapshotID, pin)
			return key, nil
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		m.pinMu.Lock()
		err = m.removePin(key)
		m.pinMu.Unlock()
		if err != nil {
			return "", err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err := m.makePinSpace(ctx, mf); err != nil {
		return "", err
	}
	if err := os.Mkdir(tmp, 0700); err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)
	ckpt, meta, err := m.loadCoreArtifacts(ctx, mf)
	if err != nil {
		return "", err
	}
	reader, err := NewLazyPageReader(ctx, LazyReaderOptions{Manifest: mf, LocalCASDir: m.cfg.L2CASDir, BackingFile: filepath.Join(tmp, "backing"), RemoteStore: m.cfg.RemoteStore, NodeRPC: m.cfg.NodeRPC, OriginPeerAddr: m.originPeer(ctx, mf)})
	if err != nil {
		return "", err
	}
	err = fallbackMaterializeDir(ctx, tmp, ckpt, meta, reader)
	if err = errors.Join(err, reader.Close()); err != nil {
		return "", err
	}
	pin, err := m.verifyPin(ctx, tmp, key, mf)
	if err != nil {
		return "", err
	}
	if err := os.Rename(tmp, key); err != nil {
		return "", err
	}
	m.notePin(mf.SnapshotID, pin)
	return key, nil
}

func verifyPinnedCore(dir string, mf *protocol.SnapshotManifest) error {
	for _, blob := range []checkpointBlob{
		{key: protocol.GVisorCheckpointImg, hash: mf.CheckpointImgHash, size: mf.CheckpointImgSize},
		{key: protocol.GVisorPagesMetaImg, hash: mf.PagesMetaImgHash, size: mf.PagesMetaImgSize},
	} {
		if blob.size == 0 && !mf.IncludeMemory && blob.hash == "" {
			continue
		}
		err := verifyLocalCheckpointBlob(filepath.Join(dir, blob.key), blob)
		if errors.Is(err, os.ErrNotExist) && blob.size == 0 && blob.hash == fmt.Sprintf("%x", blake3.Sum256(nil)) {
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// A restored cluster may reuse an address once recorded in a manifest. Only
// dial the currently registered origin, and go straight to CAS if it is gone.
func (m *Manager) originPeer(ctx context.Context, mf *protocol.SnapshotManifest) string {
	if mf.OriginNodeID == m.cfg.NodeID {
		return ""
	}
	if m.cfg.LookupPeer == nil {
		return mf.OriginPeerAddr
	}
	if mf.OriginNodeID == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, peerTimeout)
	defer cancel()
	hb, err := m.cfg.LookupPeer(ctx, mf.OriginNodeID)
	if err != nil || hb == nil || hb.NodeID != mf.OriginNodeID {
		return ""
	}
	return hb.P2PAddr
}

func pinPath(root string, mf *protocol.SnapshotManifest) (string, error) {
	// A prewarm from an incorrect page map must not satisfy a later catalog-verified restore.
	digest, err := mf.CheckpointDigest()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, digest), nil
}

// CanRestoreLocally checks whether this node can prepare the requested memory
// view while its independent pager is unavailable. Reserving a Carrier and
// starting a runtime are separate operations. Preparation rechecks the files.
func (m *Manager) CanRestoreLocally(ctx context.Context, snapshotID string) (bool, error) {
	mf, err := m.ResolveManifest(ctx, snapshotID)
	if err != nil {
		return false, err
	}
	if m.cfg.L1TmpfsDir != "" {
		pin, err := pinPath(m.cfg.L1TmpfsDir, mf)
		if err != nil {
			return false, err
		}
		if _, err := m.verifyPin(ctx, pin, pin, mf); err == nil {
			return true, nil
		}
	}
	return m.hasLocalPages(ctx, mf)
}

func (m *Manager) hasLocalPages(ctx context.Context, mf *protocol.SnapshotManifest) (bool, error) {
	for _, ch := range mf.Chunks {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if ch.ZeroChunk {
			continue
		}
		present := false
		if m.cfg.L2CASDir != "" {
			for _, path := range localChunkPaths(m.cfg.L2CASDir, ch.Blake3Hash) {
				if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() && info.Size() == int64(ch.Length) {
					present = true
					break
				}
			}
		}
		if !present {
			return false, nil
		}
	}
	return true, nil
}

// PrepareRestoreView selects the fastest Arena Tier available for restoring a resolved manifest:
// 1. L1_TMPFS: zero-copy hardlink view into host RAM tmpfs;
// 2. L2_NVME: local CAS materialization when all chunks exist on local NVMe;
// 3. L3_ARENAFS: instant FUSE mount backed by LazyPageReader (P2P + S3 Range + Hot-Page Prefetcher)!
func (m *Manager) PrepareRestoreView(ctx context.Context, mf *protocol.SnapshotManifest, viewID string) (viewPath string, tier string, copiedBytes int64, err error) {
	if mf == nil || !protocol.ValidSnapshotID(mf.SnapshotID) {
		return "", "", 0, errors.New("invalid restore manifest")
	}
	if err := mf.ValidatePageMap(); err != nil {
		return "", "", 0, err
	}
	snapshotID := mf.SnapshotID
	ctx, span := telemetry.StartSpan(ctx, "kontinue-arena", "arena.prepare_restore_view",
		attribute.String(telemetry.AttrSnapshotID, snapshotID),
		attribute.String("view.id", viewID),
	)
	defer func() {
		if tier != "" {
			span.SetAttributes(attribute.String(telemetry.AttrArenaTier, tier), attribute.Int64("restore.view_copied_bytes", copiedBytes))
		}
		telemetry.EndSpan(span, err)
	}()
	var createdViewPath string
	var retainedView bool
	defer func() {
		if err != nil && createdViewPath != "" && !retainedView {
			_ = m.ReleaseView(createdViewPath)
			_ = os.RemoveAll(createdViewPath)
		}
	}()

	if !filepath.IsLocal(viewID) || filepath.Base(viewID) != viewID || viewID == "." {
		return "", "", 0, fmt.Errorf("invalid view ID %q", viewID)
	}
	if m.cfg.L1TmpfsDir != "" {
		path, err := m.linkPin(ctx, mf, viewID)
		if err != nil {
			return "", "", 0, err
		}
		if path != "" {
			return path, TierL1Tmpfs, 0, nil
		}
	}
	viewDir := filepath.Join(m.cfg.ViewsDir, viewID)
	if err = writeWithPageReclaim(ctx, m.cfg.L2CASDir, viewDir, 0, func() error {
		return os.Mkdir(viewDir, 0700)
	}); err != nil {
		return "", "", 0, err
	}
	createdViewPath = viewDir

	allLocal, err := m.hasLocalPages(ctx, mf)
	if err != nil {
		return "", "", 0, err
	}

	req := pageRequest{Manifest: mf, Peer: m.originPeer(ctx, mf)}
	if !allLocal {
		req.HotPageIndices = m.loadPageHints(ctx, mf)
	}
	if !allLocal && m.pages != nil {
		// The page server serializes mount and release, including a prepare
		// whose caller disappeared. Its request record fences late RPCs.
		identity, err := m.registerPageRequest(ctx, viewID, viewDir, snapshotID)
		if err != nil {
			return "", "", 0, err
		}
		retainedView = true
		req.Mountpoint = identity
		result, err := m.pages.prepare(ctx, viewID, req)
		if err != nil {
			return "", "", 0, fmt.Errorf("%w: %v", ErrPageServerUnavailable, err)
		}
		h := &servedView{client: m.pages, id: viewID, identity: result.Identity}
		m.trackView(viewDir, h)
		return viewDir, TierL3ArenaFS, result.Copied, nil
	}

	tier, copiedBytes, err = m.preparePages(ctx, viewDir, req, allLocal, false)
	if err != nil {
		return "", "", 0, err
	}
	retainedView = true
	return viewDir, tier, copiedBytes, nil
}

func (m *Manager) preparePages(ctx context.Context, viewDir string, req pageRequest, allLocal, requireFUSE bool) (string, int64, error) {
	ckptBytes, metaBytes, loadErr := m.loadCoreArtifacts(ctx, req.Manifest)
	if loadErr != nil {
		return "", 0, loadErr
	}

	stagingPages := filepath.Join(m.cfg.L2CASDir, "staging", filepath.Base(viewDir), "backing.pages")
	reader, rErr := NewLazyPageReader(ctx, LazyReaderOptions{
		Manifest:       req.Manifest,
		HotPageIndices: req.HotPageIndices,
		LocalCASDir:    m.cfg.L2CASDir,
		BackingFile:    stagingPages,
		RemoteStore:    m.cfg.RemoteStore,
		OriginPeerAddr: req.Peer,
		NodeRPC:        m.cfg.NodeRPC,
		TraceAccess:    true,
	})
	if rErr != nil {
		return "", 0, rErr
	}

	if allLocal {
		if err := writeWithPageReclaim(ctx, m.cfg.L2CASDir, viewDir, uint64(len(ckptBytes)+len(metaBytes)), func() error {
			return fallbackMaterializeDir(ctx, viewDir, ckptBytes, metaBytes, reader)
		}); err != nil {
			_ = reader.Close()
			return "", 0, err
		}
		_ = reader.Close()
		m.trackView(viewDir, &plainDirHandle{dir: viewDir})
		return TierL2NVMe, reader.copiedBytes.Load(), nil
	}

	// Tier 3: Cross-node / cold-cache L3 ArenaFS FUSE lazy mount + Hot-Page Prefetcher!
	closer, mErr := mountArenaFSView(ctx, viewDir, ckptBytes, metaBytes, reader, requireFUSE)
	if mErr != nil {
		_ = reader.Close()
		return "", 0, mErr
	}
	m.trackView(viewDir, closer)
	if _, plain := closer.(*plainDirHandle); plain {
		return TierL3Materialized, reader.copiedBytes.Load(), nil
	}
	return TierL3ArenaFS, reader.copiedBytes.Load(), nil
}

type faultSource interface {
	pageHints() *pageHints
}

func (m *Manager) ReleaseView(path string) error {
	hints, err := m.unmountView(path)
	if err == nil {
		m.savePageHints(hints)
	}
	return err
}

func (m *Manager) unmountView(path string) (*pageHints, error) {
	result, err, _ := m.releases.Do(path, func() (any, error) {
		m.mu.RLock()
		closer := m.activeViews[path]
		m.mu.RUnlock()
		if closer == nil {
			return nil, nil
		}
		if err := closer.Close(); err != nil {
			return nil, err
		}
		m.mu.Lock()
		delete(m.activeViews, path)
		m.mu.Unlock()
		if src, ok := closer.(faultSource); ok {
			return src.pageHints(), nil
		}
		return nil, nil
	})
	hints, _ := result.(*pageHints)
	return hints, err
}

func (m *Manager) Shutdown() {
	if m.hookSrv != nil {
		_ = m.hookSrv.Close()
	}
	m.uploadWG.Wait()
}

func (m *Manager) Close() error {
	m.Shutdown()
	m.mu.RLock()
	paths := make([]string, 0, len(m.activeViews))
	for path := range m.activeViews {
		paths = append(paths, path)
	}
	m.mu.RUnlock()
	var err error
	for _, path := range paths {
		err = errors.Join(err, m.ReleaseView(path))
	}
	return err
}

func (m *Manager) trackView(path string, closer ViewCloser) {
	m.mu.Lock()
	m.activeViews[path] = closer
	m.mu.Unlock()
}

func (m *Manager) loadCoreArtifacts(ctx context.Context, mf *protocol.SnapshotManifest) ([]byte, []byte, error) {
	checkpoint, err := m.loadCoreArtifact(ctx, mf, protocol.GVisorCheckpointImg, mf.CheckpointImgHash, mf.CheckpointImgSize)
	if err != nil {
		return nil, nil, err
	}
	meta, err := m.loadCoreArtifact(ctx, mf, protocol.GVisorPagesMetaImg, mf.PagesMetaImgHash, mf.PagesMetaImgSize)
	if err != nil {
		return nil, nil, err
	}
	return checkpoint, meta, nil
}

func (m *Manager) loadCoreArtifact(ctx context.Context, mf *protocol.SnapshotManifest, name, hash string, size int64) ([]byte, error) {
	if !mf.IncludeMemory && hash == "" && size == 0 {
		return nil, nil
	}
	blob := checkpointBlob{key: storage.ArtifactKey(mf.SnapshotID, name), hash: hash, size: size}
	path := filepath.Join(m.cfg.L2CASDir, blob.key)
	data := bytes.NewBuffer([]byte{})
	f, localErr := os.Open(path)
	if localErr == nil {
		localErr = storage.CopyVerifiedBlob(data, f, blob.key, blob.hash, blob.size)
		_ = f.Close()
		if localErr == nil {
			return data.Bytes(), nil
		}
		data.Reset()
	}
	if m.cfg.RemoteStore == nil {
		return nil, localErr
	}
	remote, err := storage.OpenBlob(ctx, m.cfg.RemoteStore, blob.key)
	if err != nil {
		return nil, errors.Join(localErr, err)
	}
	defer remote.Close()
	if err := storage.CopyVerifiedBlob(data, remote, blob.key, blob.hash, blob.size); err != nil {
		return nil, errors.Join(localErr, err)
	}
	// A read-only or full cache can still serve the verified remote artifact.
	_ = writeAtomicFile(path, data.Bytes())
	return data.Bytes(), nil
}

// StageFilesystemLayer verifies the artifact before the runtime applies it to its private rootfs.
func (m *Manager) StageFilesystemLayer(ctx context.Context, mf *protocol.SnapshotManifest, targetDir string) (string, error) {
	if mf == nil || !protocol.ValidSnapshotID(mf.SnapshotID) {
		return "", errors.New("invalid filesystem manifest")
	}
	snapshotID := mf.SnapshotID
	if !mf.HasFilesystemLayer() {
		return "", fmt.Errorf("snapshot %s does not contain a filesystem layer", snapshotID)
	}

	key := storage.ArtifactKey(snapshotID, protocol.RootfsUpperTar)
	local, err := os.Open(filepath.Join(m.cfg.L2CASDir, key))
	var source io.ReadCloser = local
	if errors.Is(err, os.ErrNotExist) && m.cfg.RemoteStore != nil {
		source, err = storage.OpenBlob(ctx, m.cfg.RemoteStore, key)
	}
	if err != nil {
		return "", err
	}
	defer source.Close()
	stop := context.AfterFunc(ctx, func() { _ = source.Close() })
	defer stop()

	if err := os.Mkdir(targetDir, 0700); err != nil {
		return "", err
	}
	path := filepath.Join(targetDir, protocol.RootfsUpperTar)
	out, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		_ = os.Remove(targetDir)
		return "", err
	}
	digest := blake3.New(32, nil)
	_, copyErr := io.CopyN(io.MultiWriter(out, digest), source, mf.RootfsUpperTarSize)
	if err := errors.Join(copyErr, out.Close()); err != nil {
		_ = os.RemoveAll(targetDir)
		return "", fmt.Errorf("stage filesystem layer for %s: %w", snapshotID, err)
	}
	_, endErr := io.CopyN(io.Discard, source, 1)
	if !errors.Is(endErr, io.EOF) || hex.EncodeToString(digest.Sum(nil)) != mf.RootfsUpperTarHash {
		_ = os.RemoveAll(targetDir)
		return "", fmt.Errorf("filesystem layer does not match manifest for %s", snapshotID)
	}
	return path, nil
}

// chunkAndDiffGo is the pure-Go 2MiB Blake3 fallback matching crates/kontinue-arena byte-for-byte.
func (m *Manager) chunkAndDiffGo(ctx context.Context, opts IngestOptions, parent *protocol.SnapshotManifest) (*protocol.SnapshotManifest, error) {
	parentSet := make(map[string]bool)
	if parent != nil {
		for _, ch := range parent.Chunks {
			if ch.Blake3Hash != "" {
				parentSet[ch.Blake3Hash] = true
			}
		}
	}

	stageSmall := func(name string) (string, int64, error) {
		src := filepath.Join(opts.RawCheckpointDir, name)
		b, err := os.ReadFile(src)
		if os.IsNotExist(err) {
			return "", 0, nil
		}
		if err != nil {
			return "", 0, err
		}
		sum := blake3.Sum256(b)
		h := hex.EncodeToString(sum[:])
		dst := filepath.Join(m.cfg.L2CASDir, "snapshots", opts.SnapshotID, name)
		if err := writeAtomicFile(dst, b); err != nil {
			return "", 0, err
		}
		return h, int64(len(b)), nil
	}

	ckptH, ckptSz, err := stageSmall(protocol.GVisorCheckpointImg)
	if err != nil {
		return nil, err
	}
	metaH, metaSz, err := stageSmall(protocol.GVisorPagesMetaImg)
	if err != nil {
		return nil, err
	}
	rootfsH, rootfsSz, err := stageSmall(protocol.RootfsUpperTar)
	if err != nil {
		return nil, err
	}

	pagesPath := filepath.Join(opts.RawCheckpointDir, protocol.GVisorPagesImg)
	var chunks []protocol.ChunkRef
	var totalSz, dirtyBytes int64
	var dirtyCnt, reusedCnt, zeroCnt int32
	includeMem := false

	if f, openErr := os.Open(pagesPath); openErr == nil {
		includeMem = true
		defer f.Close()
		buf := make([]byte, protocol.DefaultChunkSize)
		var idx uint32
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			n, rErr := io.ReadFull(f, buf)
			if rErr == io.EOF {
				break
			}
			if rErr != nil && rErr != io.ErrUnexpectedEOF {
				return nil, rErr
			}
			slice := buf[:n]
			off := totalSz
			totalSz += int64(n)

			allZero := true
			for _, b := range slice {
				if b != 0 {
					allZero = false
					break
				}
			}
			if allZero {
				zeroCnt++
				chunks = append(chunks, protocol.ChunkRef{
					Index:     idx,
					Offset:    off,
					Length:    int32(n),
					ZeroChunk: true,
				})
			} else {
				sum := blake3.Sum256(slice)
				h := hex.EncodeToString(sum[:])
				reused := parentSet[h]
				chunkFile := filepath.Join(m.cfg.L2CASDir, storage.ChunkKey(h))
				if !reused {
					dirtyCnt++
					dirtyBytes += int64(n)
					if err := writeAtomicFile(chunkFile, slice); err != nil {
						return nil, err
					}
				} else {
					reusedCnt++
					if verifyLocalCheckpointBlob(chunkFile, checkpointBlob{key: h, hash: h, size: int64(n)}) != nil {
						if err := writeAtomicFile(chunkFile, slice); err != nil {
							return nil, err
						}
					}
				}
				chunks = append(chunks, protocol.ChunkRef{
					Index:            idx,
					Offset:           off,
					Length:           int32(n),
					Blake3Hash:       h,
					ReusedFromParent: reused,
				})
			}
			idx++
			if rErr == io.ErrUnexpectedEOF {
				break
			}
		}
	} else if !errors.Is(openErr, os.ErrNotExist) {
		return nil, openErr
	}

	mf := &protocol.SnapshotManifest{
		SchemaVersion:      1,
		SnapshotID:         opts.SnapshotID,
		Kind:               opts.Kind,
		TemplateID:         opts.TemplateID,
		BaseImage:          opts.BaseImage,
		ParentSnapshotID:   opts.ParentSnapshotID,
		CreatedAt:          time.Now().UTC(),
		IncludeMemory:      includeMem,
		ChunkSize:          protocol.DefaultChunkSize,
		CheckpointImgHash:  ckptH,
		CheckpointImgSize:  ckptSz,
		PagesMetaImgHash:   metaH,
		PagesMetaImgSize:   metaSz,
		PagesImgTotalSize:  totalSz,
		DirtyMemoryBytes:   dirtyBytes,
		DirtyChunkCount:    dirtyCnt,
		ReusedChunkCount:   reusedCnt,
		ZeroChunkCount:     zeroCnt,
		RootfsUpperTarHash: rootfsH,
		RootfsUpperTarSize: rootfsSz,
		Chunks:             chunks,
		OriginNodeID:       m.cfg.NodeID,
		OriginPeerAddr:     m.cfg.P2PAddr,
		Fingerprint:        opts.Fingerprint,
	}
	return mf, nil
}

func cloneDirHardlinks(srcDir, dstDir string) error {
	for _, name := range []string{protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.GVisorPagesImg} {
		if err := os.Link(filepath.Join(srcDir, name), filepath.Join(dstDir, name)); err != nil {
			return err
		}
	}
	return nil
}

// WriteCheckpointDescriptor supplies Kubelet's requested output on a replayed CRI call.
func (m *Manager) WriteCheckpointDescriptor(path string, mf *protocol.SnapshotManifest, uri string) error {
	localManifest := filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(mf.SnapshotID, protocol.ManifestFileName))
	return writeKubeletCheckpointTar(path, mf, uri, localManifest)
}

func writeKubeletCheckpointTar(tarPath string, mf *protocol.SnapshotManifest, manifestURI, localArenaPath string) error {
	desc := protocol.KubeletCheckpointDescriptor{
		SnapshotID:     mf.SnapshotID,
		ArenaLocalPath: localArenaPath,
		ManifestURI:    manifestURI,
		CreatedAt:      mf.CreatedAt,
		TotalBytes:     mf.PagesImgTotalSize + mf.CheckpointImgSize + mf.PagesMetaImgSize,
		DirtyBytes:     mf.DirtyMemoryBytes,
	}
	descRaw, err := json.MarshalIndent(desc, "", "  ")
	if err != nil {
		return err
	}
	mfRaw, err := json.MarshalIndent(mf, "", "  ")
	if err != nil {
		return err
	}

	dir := filepath.Dir(tarPath)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".checkpoint-*.tar")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	tw := tar.NewWriter(f)
	addEntry := func(name string, body []byte) error {
		if err := tw.WriteHeader(&tar.Header{
			Name:    name,
			Mode:    0o600,
			Size:    int64(len(body)),
			ModTime: mf.CreatedAt,
		}); err != nil {
			return err
		}
		_, err := tw.Write(body)
		return err
	}
	err = addEntry("kontinue-descriptor.json", descRaw)
	if err == nil {
		err = addEntry(protocol.ManifestFileName, mfRaw)
	}
	if err = errors.Join(err, tw.Close()); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), tarPath); err != nil {
		return err
	}
	return syncDirectory(dir)
}
