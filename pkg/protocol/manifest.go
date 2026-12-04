package protocol

import (
	"encoding/hex"
	"fmt"
	"time"
)

const (
	// DefaultChunkSize is 2 MiB, aligned with Linux Transparent Hugepages (PMD) and gVisor MemoryFile blocks.
	DefaultChunkSize = 2 * 1024 * 1024

	GVisorCheckpointImg = "checkpoint.img"
	GVisorPagesMetaImg  = "pages_meta.img"
	GVisorPagesImg      = "pages.img"
	RootfsUpperTar      = "rootfs-upper.tar"
	ManifestFileName    = "kontinue-manifest.json"
	HotPagesFileName    = "hot-pages.idx"
)

type SnapshotKind string

const (
	SnapshotKindGoldenTemplate SnapshotKind = "GoldenTemplate"
	SnapshotKindSessionSuspend SnapshotKind = "SessionSuspend"
	SnapshotKindLiveFork       SnapshotKind = "LiveFork"
	SnapshotKindPersistent     SnapshotKind = "Persistent"
)

// CompatibilityFingerprint captures node CPU and runtime attributes required for safe memory restore.
// Note: GPUDriverVersion is reserved as an optional field for future post-MVP cuda-checkpoint extensions.
type CompatibilityFingerprint struct {
	Architecture     string   `json:"architecture"`
	CPUProfileHash   string   `json:"cpuProfileHash"`
	CPUFeatures      []string `json:"cpuFeatures,omitempty"`
	RunscVersion     string   `json:"runscVersion"`
	KernelRelease    string   `json:"kernelRelease,omitempty"`
	Arm64NoPauth     *bool    `json:"arm64NoPauth,omitempty"`
	GPUDriverVersion string   `json:"gpuDriverVersion,omitempty"`
}

// SameArchitecture is the minimum requirement for applying a snapshot's filesystem layer.
func (fp CompatibilityFingerprint) SameArchitecture(node CompatibilityFingerprint) bool {
	return fp.Architecture != "" && fp.Architecture == node.Architecture
}

// CompatibleWith requires positive evidence from both the checkpoint and the target worker.
func (fp CompatibilityFingerprint) CompatibleWith(node CompatibilityFingerprint) bool {
	if !fp.SameArchitecture(node) || fp.CPUProfileHash == "" || fp.CPUProfileHash != node.CPUProfileHash {
		return false
	}
	if fp.RunscVersion == "" || fp.RunscVersion == "runsc-unknown" || fp.RunscVersion != node.RunscVersion {
		return false
	}
	return fp.Architecture != "arm64" ||
		(fp.Arm64NoPauth != nil && node.Arm64NoPauth != nil && *fp.Arm64NoPauth == *node.Arm64NoPauth)
}

// ChunkRef maps a 2 MiB slice of pages.img to a content-addressed Blake3 chunk in CAS or a parent snapshot layer.
type ChunkRef struct {
	Index            uint32 `json:"index"`
	Offset           int64  `json:"offset"`
	Length           int32  `json:"length"`
	Blake3Hash       string `json:"blake3Hash,omitempty"`
	ZeroChunk        bool   `json:"zeroChunk,omitempty"`
	ReusedFromParent bool   `json:"reusedFromParent,omitempty"`
}

// SnapshotManifest is shared identically between Go services and Rust kontinue-arena-helper.
type SnapshotManifest struct {
	SchemaVersion      int                      `json:"schemaVersion"`
	SnapshotID         string                   `json:"snapshotId"`
	Kind               SnapshotKind             `json:"kind"`
	TemplateID         string                   `json:"templateId,omitempty"`
	BaseImage          string                   `json:"baseImage"`
	ParentSnapshotID   string                   `json:"parentSnapshotId,omitempty"`
	CreatedAt          time.Time                `json:"createdAt"`
	IncludeMemory      bool                     `json:"includeMemory"`
	ChunkSize          int32                    `json:"chunkSize"`
	CheckpointImgHash  string                   `json:"checkpointImgHash,omitempty"`
	CheckpointImgSize  int64                    `json:"checkpointImgSize,omitempty"`
	PagesMetaImgHash   string                   `json:"pagesMetaImgHash,omitempty"`
	PagesMetaImgSize   int64                    `json:"pagesMetaImgSize,omitempty"`
	PagesImgTotalSize  int64                    `json:"pagesImgTotalSize"`
	DirtyMemoryBytes   int64                    `json:"dirtyMemoryBytes"`
	DirtyChunkCount    int32                    `json:"dirtyChunkCount"`
	ReusedChunkCount   int32                    `json:"reusedChunkCount"`
	ZeroChunkCount     int32                    `json:"zeroChunkCount"`
	RootfsUpperTarHash string                   `json:"rootfsUpperTarHash,omitempty"`
	RootfsUpperTarSize int64                    `json:"rootfsUpperTarSize,omitempty"`
	Chunks             []ChunkRef               `json:"chunks,omitempty"`
	HotPageIndices     []uint32                 `json:"hotPageIndices,omitempty"`
	OriginNodeID       string                   `json:"originNodeId"`
	OriginPeerAddr     string                   `json:"originPeerAddr,omitempty"`
	BootstrapToken     string                   `json:"bootstrapToken,omitempty"`
	Fingerprint        CompatibilityFingerprint `json:"fingerprint"`
}

// ValidChunkHash checks the canonical, lowercase BLAKE3 object name.
func ValidChunkHash(hash string) bool {
	if len(hash) != 64 {
		return false
	}
	for i := range len(hash) {
		c := hash[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// ValidSnapshotID requires one path component below the snapshot root.
func ValidSnapshotID(id string) bool { return validStorageID(id) }

// ValidatePageMap ensures that every logical byte can be recovered from an
// explicit zero run or a content-addressed object before any page is exposed.
func (m *SnapshotManifest) ValidatePageMap() error {
	if m == nil {
		return fmt.Errorf("missing snapshot manifest")
	}
	if m.SchemaVersion < 0 || m.SchemaVersion > 1 {
		return fmt.Errorf("unsupported snapshot manifest version %d", m.SchemaVersion)
	}
	size := m.ChunkSize
	if size == 0 && m.SchemaVersion == 0 {
		size = DefaultChunkSize
	}
	var end, dirtyBytes int64
	var dirty, reused, zero int32
	for i, ch := range m.Chunks {
		if ch.Index != uint32(i) || ch.Offset != end || ch.Length <= 0 || ch.Length > size ||
			(i+1 < len(m.Chunks) && ch.Length != size) || int64(ch.Length) > m.PagesImgTotalSize-end {
			return fmt.Errorf("invalid page map at chunk %d", i)
		}
		end += int64(ch.Length)
		if ch.ZeroChunk {
			if ch.Blake3Hash != "" || ch.ReusedFromParent {
				return fmt.Errorf("ambiguous zero chunk %d", i)
			}
			zero++
			continue
		}
		if !ValidChunkHash(ch.Blake3Hash) {
			return fmt.Errorf("invalid digest for chunk %d", i)
		}
		if ch.ReusedFromParent {
			reused++
		} else {
			dirty++
			dirtyBytes += int64(ch.Length)
		}
	}
	if end != m.PagesImgTotalSize || (m.SchemaVersion == 1 && !m.IncludeMemory && end != 0) {
		return fmt.Errorf("incomplete page map")
	}
	if m.SchemaVersion == 1 && (dirtyBytes != m.DirtyMemoryBytes || dirty != m.DirtyChunkCount || reused != m.ReusedChunkCount || zero != m.ZeroChunkCount) {
		return fmt.Errorf("page counts disagree with manifest")
	}
	return nil
}

// HasFilesystemLayer reports whether a checkpoint declares a verifiable rootfs artifact.
func (m *SnapshotManifest) HasFilesystemLayer() bool {
	if m == nil || m.RootfsUpperTarSize <= 0 || len(m.RootfsUpperTarHash) != 64 {
		return false
	}
	_, err := hex.DecodeString(m.RootfsUpperTarHash)
	return err == nil
}

// KubeletCheckpointDescriptor is written inside /var/lib/kubelet/checkpoints/checkpoint-*.tar
// to satisfy Kubelet's native POST /checkpoint/{ns}/{pod}/{container} API without copying multi-GB RAM files twice.
type KubeletCheckpointDescriptor struct {
	SnapshotID     string    `json:"snapshotId"`
	ArenaLocalPath string    `json:"arenaLocalPath"`
	ManifestURI    string    `json:"manifestUri,omitempty"`
	CreatedAt      time.Time `json:"createdAt"`
	TotalBytes     int64     `json:"totalBytes"`
	DirtyBytes     int64     `json:"dirtyBytes"`
}
