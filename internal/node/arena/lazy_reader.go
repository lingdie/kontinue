package arena

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kontinue-sh/kontinue/internal/noderpc"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"lukechampine.com/blake3"
)

const peerTimeout = 300 * time.Millisecond

// LazyPageReader backs L3 ArenaFS virtual pages.img files:
// - Serves zero-page holes at 0 I/O cost;
// - Deduplicates concurrent page faults on the same 2MiB chunk via singleflight;
// - Fetches missing chunks in priority order: Local L2 CAS -> OriginNode P2P -> S3/CAS Backend;
// - Optionally records first-touch chunk indices for subsequent restores;
// - Runs a bounded background Hot-Page Prefetcher.
type LazyPageReader struct {
	hotPages    []uint32
	manifest    *protocol.SnapshotManifest
	localCASDir string
	remoteStore storage.Backend
	sparseFile  *os.File
	ready       []atomic.Bool
	sf          singleflight.Group
	copiedBytes atomic.Int64

	peerConn       *grpc.ClientConn
	peerClient     *protocol.NodeArenaP2PClient
	peerRetryAfter atomic.Int64

	traceAccess   bool
	traceMu       sync.Mutex
	seenFault     map[uint32]bool
	faultSequence []uint32

	cancelPrefetch context.CancelFunc
	prefetchWG     sync.WaitGroup
	closeOnce      sync.Once
}

type LazyReaderOptions struct {
	HotPageIndices []uint32
	NodeRPC        *noderpc.Identity
	Manifest       *protocol.SnapshotManifest
	LocalCASDir    string
	BackingFile    string
	RemoteStore    storage.Backend
	OriginPeerAddr string
	TraceAccess    bool
}

func NewLazyPageReader(ctx context.Context, opts LazyReaderOptions) (*LazyPageReader, error) {
	if err := opts.Manifest.ValidatePageMap(); err != nil {
		return nil, err
	}
	var f *os.File
	err := writeWithPageReclaim(ctx, opts.LocalCASDir, opts.BackingFile, 0, func() error {
		if err := os.MkdirAll(filepath.Dir(opts.BackingFile), 0o700); err != nil {
			return err
		}
		var err error
		f, err = os.OpenFile(opts.BackingFile, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			return err
		}
		if err := f.Truncate(opts.Manifest.PagesImgTotalSize); err != nil {
			_ = f.Close()
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	r := &LazyPageReader{
		manifest:    opts.Manifest,
		hotPages:    opts.HotPageIndices,
		localCASDir: opts.LocalCASDir,
		remoteStore: opts.RemoteStore,
		sparseFile:  f,
		ready:       make([]atomic.Bool, len(opts.Manifest.Chunks)),
		traceAccess: opts.TraceAccess,
		seenFault:   make(map[uint32]bool),
	}
	for i, ch := range opts.Manifest.Chunks {
		if ch.ZeroChunk {
			r.ready[i].Store(true)
		}
	}

	if opts.OriginPeerAddr != "" && (opts.NodeRPC == nil || opts.Manifest.OriginNodeID != "") {
		creds, err := opts.NodeRPC.ClientCredentials(opts.Manifest.OriginNodeID)
		if err != nil {
			_ = r.Close()
			return nil, err
		}
		if cc, dialErr := grpc.NewClient(opts.OriginPeerAddr,
			grpc.WithTransportCredentials(creds),
			grpc.WithUnaryInterceptor(telemetry.UnaryClientInterceptor("arena-lazy-p2p")),
			grpc.WithStreamInterceptor(telemetry.StreamClientInterceptor("arena-lazy-p2p")),
		); dialErr == nil {
			r.peerConn = cc
			r.peerClient = protocol.NewNodeArenaP2PClient(cc)
		}
	}
	return r, nil
}

func (r *LazyPageReader) Size() int64 {
	return r.manifest.PagesImgTotalSize
}

func (r *LazyPageReader) RecordedHotPages() []uint32 {
	r.traceMu.Lock()
	defer r.traceMu.Unlock()
	return append([]uint32(nil), r.faultSequence...)
}

func (r *LazyPageReader) recordTouch(chunkIdx uint32) {
	if !r.traceAccess {
		return
	}
	r.traceMu.Lock()
	if len(r.faultSequence) < maxHotChunks && !r.seenFault[chunkIdx] {
		r.seenFault[chunkIdx] = true
		r.faultSequence = append(r.faultSequence, chunkIdx)
	}
	r.traceMu.Unlock()
}

// ReadAt satisfies random pread() calls from gVisor's AsyncMFLoader via ArenaFS FUSE.
func (r *LazyPageReader) ReadAt(ctx context.Context, dest []byte, off int64) (int, error) {
	totalSize := r.manifest.PagesImgTotalSize
	if off < 0 {
		return 0, fmt.Errorf("negative page image offset")
	}
	if off >= totalSize {
		return 0, io.EOF
	}
	maxRead := int64(len(dest))
	if maxRead > totalSize-off {
		maxRead = totalSize - off
	}
	if maxRead <= 0 {
		return 0, nil
	}

	chunkSize := int64(r.manifest.ChunkSize)
	if chunkSize <= 0 {
		chunkSize = protocol.DefaultChunkSize
	}
	firstIdx := int(off / chunkSize)
	lastIdx := int((off + maxRead - 1) / chunkSize)
	if lastIdx >= len(r.manifest.Chunks) {
		lastIdx = len(r.manifest.Chunks) - 1
	}

	for idx := firstIdx; idx <= lastIdx; idx++ {
		r.recordTouch(uint32(idx))
		if err := r.ensureChunk(ctx, idx); err != nil {
			return 0, err
		}
	}

	n, err := r.sparseFile.ReadAt(dest[:maxRead], off)
	if err != nil && err != io.EOF {
		return n, err
	}
	if off+int64(n) >= totalSize && n < len(dest) {
		return n, io.EOF
	}
	return n, nil
}

func (r *LazyPageReader) ensureChunk(ctx context.Context, idx int) error {
	if idx < 0 || idx >= len(r.manifest.Chunks) {
		return nil
	}
	if r.ready[idx].Load() {
		return nil
	}
	ch := r.manifest.Chunks[idx]

	ctx, span := telemetry.StartSpan(ctx, "kontinue-arena", "arena.page_fault",
		attribute.String(telemetry.AttrSnapshotID, r.manifest.SnapshotID),
		attribute.Int(telemetry.AttrChunkIndex, idx),
		attribute.String(telemetry.AttrChunkHash, ch.Blake3Hash),
	)
	var retErr error
	defer func() { telemetry.EndSpan(span, retErr) }()

	val, err, _ := r.sf.Do(strconv.Itoa(idx), func() (any, error) {
		if r.ready[idx].Load() {
			return "already_ready", nil
		}
		data, source, fetchErr := r.fetchChunkBytes(ctx, ch)
		if fetchErr != nil {
			return "", fetchErr
		}
		var written int
		wErr := writeWithPageReclaim(ctx, r.localCASDir, r.sparseFile.Name(), uint64(len(data)), func() error {
			n, err := r.sparseFile.WriteAt(data[written:], ch.Offset+int64(written))
			written += n
			r.copiedBytes.Add(int64(n))
			return err
		})
		if wErr != nil {
			return "", wErr
		}
		// Allocate the active view before the optional second copy on disk.
		if source != "local_cas" && r.localCASDir != "" {
			if _, err := os.Stat(filepath.Join(r.localCASDir, storage.ChunkKey(ch.Blake3Hash))); errors.Is(err, os.ErrNotExist) {
				cacheDownloadedPage(ctx, r.localCASDir, ch.Blake3Hash, data)
			}
		}
		r.ready[idx].Store(true)
		return source, nil
	})
	if err != nil {
		retErr = err
		return err
	}
	if src, ok := val.(string); ok {
		span.SetAttributes(attribute.String(telemetry.AttrChunkSource, src))
	}
	return nil
}

// The manifest supplies the expected length. Verify the stream before caching
// or exposing it, reading at most one extra byte to detect an extended object.
func readVerifiedChunk(src io.Reader, ch protocol.ChunkRef) ([]byte, error) {
	var data bytes.Buffer
	data.Grow(min(int(ch.Length), protocol.DefaultChunkSize))
	if err := storage.CopyVerifiedBlob(&data, src, ch.Blake3Hash, ch.Blake3Hash, int64(ch.Length)); err != nil {
		return nil, err
	}
	return data.Bytes(), nil
}

func (r *LazyPageReader) fetchChunkBytes(ctx context.Context, ch protocol.ChunkRef) ([]byte, string, error) {
	hash := ch.Blake3Hash
	key := storage.ChunkKey(hash)
	var repairPath string
	if r.localCASDir != "" {
		for i, path := range localChunkPaths(r.localCASDir, hash) {
			f, err := os.Open(path)
			if err != nil {
				continue
			}
			data, err := readVerifiedChunk(f, ch)
			_ = f.Close()
			if err == nil {
				if i == 1 {
					touchCachedPage(path)
					repairCapturedPage(repairPath, data)
				}
				return data, "local_cas", nil
			}
			if i == 0 && errors.Is(err, storage.ErrBlobIntegrity) {
				repairPath = path
			}
		}
	}
	// Priority 1: Stream directly from OriginNode's L1/L2 Arena over gRPC P2P.
	if r.peerClient != nil && (r.remoteStore == nil || time.Now().UnixNano() >= r.peerRetryAfter.Load()) {
		peerCtx := ctx
		cancel := func() {}
		if r.remoteStore != nil {
			peerCtx, cancel = context.WithTimeout(ctx, peerTimeout)
		}
		resp, err := r.peerClient.GetChunk(peerCtx, &protocol.GetChunkRequest{Blake3Hash: hash})
		cancel()
		if err == nil && len(resp.Data) == int(ch.Length) && validChunkData(resp.Data, hash) {
			repairCapturedPage(repairPath, resp.Data)
			return resp.Data, "p2p_peer", nil
		}
		if ctx.Err() == nil && (status.Code(err) == codes.DeadlineExceeded || status.Code(err) == codes.Unavailable) {
			r.peerRetryAfter.Store(time.Now().Add(5 * time.Second).UnixNano())
		}
	}

	// Priority 2: Fetch from durable Object Storage CAS (S3/MinIO).
	if r.remoteStore != nil {
		f, err := storage.OpenBlob(ctx, r.remoteStore, key)
		if err != nil {
			return nil, "", fmt.Errorf("fetch chunk %s from remote CAS: %w", hash, err)
		}
		defer f.Close()
		data, err := readVerifiedChunk(f, ch)
		if err != nil {
			return nil, "", fmt.Errorf("verify remote chunk %s: %w", hash, err)
		}
		repairCapturedPage(repairPath, data)
		return data, "s3_cas", nil
	}

	return nil, "", fmt.Errorf("chunk %s unavailable in local CAS, P2P, or remote store", hash)
}

func validChunkData(data []byte, expectedHash string) bool {
	sum := blake3.Sum256(data)
	return hex.EncodeToString(sum[:]) == expectedHash
}

// StartHotPagePrefetcher proactively warms known hot pages in observed first-touch order
// followed by remaining cold pages in the background without blocking foreground faults.
func (r *LazyPageReader) StartHotPagePrefetcher(parentCtx context.Context, workers int) {
	if workers <= 0 {
		workers = 4
	}
	ctx, cancel := context.WithCancel(parentCtx)
	r.cancelPrefetch = cancel

	order := make([]int, 0, len(r.manifest.Chunks))
	queued := make(map[int]bool, len(r.manifest.Chunks))
	for _, hotIdx := range r.hotPages {
		i := int(hotIdx)
		if i >= 0 && i < len(r.manifest.Chunks) && !queued[i] {
			queued[i] = true
			order = append(order, i)
		}
	}
	for i := range r.manifest.Chunks {
		if !queued[i] {
			order = append(order, i)
		}
	}

	ch := make(chan int, len(order))
	for _, idx := range order {
		if !r.ready[idx].Load() {
			ch <- idx
		}
	}
	close(ch)

	for w := 0; w < workers; w++ {
		r.prefetchWG.Add(1)
		go func() {
			defer r.prefetchWG.Done()
			for idx := range ch {
				if ctx.Err() != nil {
					return
				}
				_ = r.ensureChunk(ctx, idx)
			}
		}()
	}
}

// WarmAll eagerly populates all non-zero chunks into the backing sparse file.
func (r *LazyPageReader) WarmAll(ctx context.Context) error {
	for i := range r.manifest.Chunks {
		if err := r.ensureChunk(ctx, i); err != nil {
			return err
		}
	}
	return nil
}

func (r *LazyPageReader) Close() error {
	var closeErr error
	r.closeOnce.Do(func() {
		if r.cancelPrefetch != nil {
			r.cancelPrefetch()
		}
		r.prefetchWG.Wait()
		if r.peerConn != nil {
			_ = r.peerConn.Close()
		}
		if r.sparseFile != nil {
			name := r.sparseFile.Name()
			dir := filepath.Dir(name)
			closeErr = r.sparseFile.Close()
			_ = os.Remove(name)
			// backing.pages lives in staging/<viewID>/. The staging root itself stays.
			if filepath.Base(filepath.Dir(dir)) == "staging" {
				_ = os.RemoveAll(dir)
			}
		}
	})
	return closeErr
}

func writeAtomicFile(dst string, data []byte) error {
	return writeAtomic(dst, func(f *os.File) error {
		_, err := f.Write(data)
		return err
	})
}

func writeAtomic(dst string, write func(*os.File) error) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(dst), ".chunk-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = write(f)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), dst)
}
