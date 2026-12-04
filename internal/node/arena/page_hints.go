package arena

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// Keep the first touches only. All remaining chunks still enter the prefetch queue.
const maxHotChunks = 4096
const maxHintBytes = 12*maxHotChunks + 256

type pageHints struct {
	Digest string   `json:"digest"`
	Order  []uint32 `json:"order"`
}

// PageHintStore shares optional read-ahead advice between worker controllers.
type PageHintStore interface {
	ReadPageHints(ctx context.Context, digest string) ([]byte, error)
	WritePageHints(ctx context.Context, digest string, data []byte) error
}

func (m *Manager) savePageHints(h *pageHints) {
	if h == nil || !protocol.ValidChunkHash(h.Digest) || len(h.Order) == 0 || len(h.Order) > maxHotChunks {
		return
	}
	data, err := json.Marshal(h)
	if err != nil {
		return
	}
	// Bound the on-disk advisory cache to 256 files. Each slot carries its full identity.
	if m.cfg.L2CASDir != "" {
		_ = writeAtomicFile(m.hintPath(h.Digest), data)
	}
	if m.cfg.PageHints != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()
		_ = m.cfg.PageHints.WritePageHints(ctx, h.Digest, data)
	}
}

func (m *Manager) hintPath(digest string) string {
	return filepath.Join(m.cfg.L2CASDir, "prefetch", digest[:2]+".json")
}

func (m *Manager) loadPageHints(ctx context.Context, mf *protocol.SnapshotManifest) []uint32 {
	digest, err := mf.CheckpointDigest()
	if err != nil {
		return nil
	}
	var h pageHints
	valid := func(data []byte) bool {
		h = pageHints{}
		return len(data) <= maxHintBytes && json.Unmarshal(data, &h) == nil && h.Digest == digest && len(h.Order) > 0 && len(h.Order) <= maxHotChunks
	}
	var cached bool
	if m.cfg.L2CASDir != "" {
		if f, err := os.Open(m.hintPath(digest)); err == nil {
			data, err := io.ReadAll(io.LimitReader(f, maxHintBytes+1))
			_ = f.Close()
			cached = err == nil && valid(data)
		}
	}
	if !cached && m.cfg.PageHints != nil {
		ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		defer cancel()
		data, err := m.cfg.PageHints.ReadPageHints(ctx, digest)
		cached = err == nil && valid(data)
	}
	if !cached {
		return nil
	}
	return h.Order
}
