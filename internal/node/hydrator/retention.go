package hydrator

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

const releaseGrace = 2 * time.Minute

type retentionCollector struct {
	mu      sync.Mutex
	pending *retentionProposal
}

type retentionProposal struct {
	request   protocol.RetentionReview
	deadline  time.Time
	snapshots map[string]*arena.SnapshotCandidate
	records   map[protocol.ReleaseCandidate]fs.FileInfo
	approved  *protocol.RetentionReview
}

func (s *Service) RetentionReview() *protocol.RetentionReview {
	g := &s.retention
	g.mu.Lock()
	defer g.mu.Unlock()
	if p := g.pending; p != nil && p.approved == nil && time.Now().Before(p.deadline) {
		return &p.request
	}
	return nil
}

// Only the sampler can touch files. The control RPC can narrow a single
// outstanding proposal, never introduce a new identity or extend its life.
func (s *Service) ReviewRetention(ctx context.Context, r *protocol.RetentionReview) (*protocol.RetentionReviewResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !r.Valid() {
		return nil, status.Error(codes.InvalidArgument, "invalid retention review")
	}
	g := &s.retention
	g.mu.Lock()
	defer g.mu.Unlock()
	p := g.pending
	rejected := &protocol.RetentionReviewResponse{}
	if p == nil || p.request.ID != r.ID || p.approved != nil || !time.Now().Before(p.deadline) {
		return rejected, nil
	}
	for _, id := range r.Snapshots {
		if p.snapshots[id] == nil {
			return rejected, nil
		}
	}
	for _, record := range r.Releases {
		if p.records[record] == nil {
			return rejected, nil
		}
	}
	p.approved = &protocol.RetentionReview{ID: r.ID, Snapshots: slices.Clone(r.Snapshots), Releases: slices.Clone(r.Releases)}
	return &protocol.RetentionReviewResponse{Accepted: true}, nil
}

// A batch comes from the normal Arena walk. Incomplete scans cannot
// consume a previous approval. No network call holds an ownership lock.
func (s *Service) ReclaimRetired(ctx context.Context, batch *arena.RetentionBatch) (int, error) {
	g := &s.retention
	g.mu.Lock()
	p := g.pending
	if p != nil && !time.Now().Before(p.deadline) {
		p = nil
		g.pending = nil
	}
	if batch == nil || (p != nil && p.approved == nil) {
		g.mu.Unlock()
		return 0, nil
	}
	g.pending = nil
	g.mu.Unlock()
	if p == nil && len(batch.Snapshots)+len(batch.Releases) == 0 {
		batch.Advance()
		return 0, nil
	}
	owners := s.retentionOwners(ctx, batch)
	if owners == nil {
		return 0, ctx.Err()
	}
	if p != nil {
		removed, err := s.reclaimReleases(ctx, p, owners)
		if s.cfg.Arena != nil {
			for _, id := range p.approved.Snapshots {
				unused := func() bool { return s.snapshotUnused(owners, id) }
				if !unused() {
					continue
				}
				n, sweepErr := s.cfg.Arena.ReclaimSnapshot(ctx, id, p.snapshots[id], p.deadline, unused)
				removed += n
				if sweepErr != nil {
					return removed, errors.Join(err, sweepErr)
				}
			}
		}
		return removed, err
	}

	batch.Advance()
	p = &retentionProposal{deadline: time.Now().Add(time.Minute), snapshots: make(map[string]*arena.SnapshotCandidate), records: make(map[protocol.ReleaseCandidate]fs.FileInfo)}
	for id, candidate := range batch.Snapshots {
		if !s.snapshotUnused(owners, id) {
			continue
		}
		p.snapshots[id] = candidate
		p.request.Snapshots = append(p.request.Snapshots, id)
	}
	if s.cfg.Carriers != nil {
		for _, info := range batch.Releases {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			if time.Since(info.ModTime()) < releaseGrace {
				continue
			}
			if record, ok := s.journal.releaseCandidate(info); ok && !owners.protects(record) {
				p.records[record] = info
				p.request.Releases = append(p.request.Releases, record)
			}
		}
	}
	if len(p.records)+len(p.snapshots) > 0 {
		var id [32]byte
		rand.Read(id[:])
		p.request.ID = hex.EncodeToString(id[:])
		g.mu.Lock()
		g.pending = p
		g.mu.Unlock()
	}
	return 0, nil
}

func (j ownershipJournal) readEntry(info fs.FileInfo) ([]byte, bool) {
	f, err := os.OpenFile(filepath.Join(string(j), info.Name()), os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	now, err := f.Stat()
	if err != nil || !os.SameFile(info, now) || !now.Mode().IsRegular() || now.Sys().(*syscall.Stat_t).Nlink != 1 || now.Size() != info.Size() || !info.ModTime().Equal(now.ModTime()) {
		return nil, false
	}
	raw, err := io.ReadAll(io.LimitReader(f, info.Size()+1))
	if err != nil || int64(len(raw)) != info.Size() {
		return nil, false
	}
	return raw, true
}

// Read only complete canonical journal entries written by persistMeasured.
// Unknown fields, links, truncated JSON and UID-less acknowledgements stay.
func (j ownershipJournal) releaseCandidate(info fs.FileInfo) (protocol.ReleaseCandidate, bool) {
	var record protocol.ReleaseCandidate
	if info.Size() <= 0 || info.Size() > 4096 {
		return record, false
	}
	raw, ok := j.readEntry(info)
	if !ok {
		return record, false
	}
	var uid string
	var value any
	if key, ok := strings.CutSuffix(info.Name(), ".receipt"); ok {
		var response protocol.ReleaseSlotResponse
		if json.Unmarshal(raw, &response) != nil || !response.Released {
			return record, false
		}
		uid = response.PodUID
		value = response
		record.ReceiptKey = key
	} else {
		if json.Unmarshal(raw, &uid) != nil || filepath.Base(j.retirement(uid)) != info.Name() {
			return record, false
		}
		value = uid
	}
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(raw, append(canonical, '\n')) || uid == "" {
		return record, false
	}
	record.PodHash = protocol.PodUIDHash(uid)
	return record, true
}

func (s *Service) reclaimReleases(ctx context.Context, p *retentionProposal, owners *retentionOwners) (int, error) {
	if len(p.approved.Releases) == 0 {
		return 0, nil
	}
	// Include not-ready sandboxes. The watcher's ready cache cannot prove
	// disappearance and a missing Kubernetes Pod may still have a runtime.
	list, err := s.cfg.Carriers.ListPodSandbox(ctx, &runtimeapi.ListPodSandboxRequest{})
	if err != nil {
		return 0, err
	}
	if list == nil {
		return 0, errors.New("missing CRI inventory")
	}
	live := make(map[string]bool)
	for _, pod := range list.Items {
		uid := pod.GetMetadata().GetUid()
		if uid == "" {
			return 0, errors.New("incomplete CRI inventory")
		}
		live[protocol.PodUIDHash(uid)] = true
	}
	dir, err := os.OpenFile(string(s.journal), os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return 0, err
	}
	defer dir.Close()
	removed := 0
	for _, record := range p.approved.Releases {
		if live[record.PodHash] || owners.protects(record) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return removed, err
		}
		info := p.records[record]
		if current, ok := s.journal.releaseCandidate(info); !ok || current != record {
			continue
		}
		s.mu.Lock()
		if !s.ownersCurrentLocked(owners) || !time.Now().Before(p.deadline) {
			s.mu.Unlock()
			break
		}
		var st unix.Stat_t
		err = unix.Fstatat(int(dir.Fd()), info.Name(), &st, unix.AT_SYMLINK_NOFOLLOW)
		old := info.Sys().(*syscall.Stat_t)
		if err == nil && st.Dev == old.Dev && st.Ino == old.Ino && st.Mode&unix.S_IFMT == unix.S_IFREG && st.Nlink == 1 && st.Size == old.Size {
			err = unix.Unlinkat(int(dir.Fd()), info.Name(), 0)
			if err == nil {
				removed++
			}
		}
		s.mu.Unlock()
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return removed, err
		}
	}
	if removed > 0 {
		return removed, dir.Sync()
	}
	return 0, nil
}
