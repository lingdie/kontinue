package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

var (
	ErrMissingTenant       = errors.New("tenant ID is required")
	ErrSandboxExists       = errors.New("sandbox ID is already in use")
	ErrVolumeExists        = errors.New("volume ID is already in use")
	ErrSnapshotExists      = errors.New("snapshot ID is already in use")
	ErrNotFound            = errors.New("record not found")
	ErrStaleExecutionFence = errors.New("stale executionId rejected by route fence")
	ErrNoIdleCarrierSlot   = errors.New("no pre-warmed carrier pod slot available")
	ErrTransitionLocked    = errors.New("sandbox state transition already in progress")
)

const AdmissionTTL = 2 * time.Minute
const SandboxDeleteReceiptTTL = 24 * time.Hour

type SandboxState string

const (
	SandboxStateCreating   SandboxState = "CREATING"
	SandboxStateRunning    SandboxState = "RUNNING"
	SandboxStateSuspending SandboxState = "SUSPENDING"
	SandboxStateSuspended  SandboxState = "SUSPENDED"
	SandboxStateResuming   SandboxState = "RESUMING"
	SandboxStateDeleting   SandboxState = "DELETING"
	SandboxStateTerminated SandboxState = "TERMINATED"
	SandboxStateFailed     SandboxState = "FAILED"
)

const TemplateCapturing = "Capturing"

type TemplateBuild struct {
	RequireEgressPolicy bool                 `json:"requireEgressPolicy,omitempty"`
	SnapshotID          string               `json:"snapshotId"`
	LifecycleID         string               `json:"lifecycleId"`
	BootstrapToken      string               `json:"bootstrapToken"`
	AccessToken         string               `json:"accessToken"`
	Slot                protocol.CarrierSlot `json:"slot"`
	PeerAddr            string               `json:"peerAddr,omitempty"`
	GuestEndpoint       string               `json:"guestEndpoint,omitempty"`
	StartedAt           time.Time            `json:"startedAt"`
	Failed              bool                 `json:"failed,omitempty"`
}

type TemplateBuildRecord struct {
	Version       int       `json:"version"`
	SnapshotID    string    `json:"snapshotId,omitempty"`
	Phase         string    `json:"phase"`
	StatusMessage string    `json:"statusMessage,omitempty"`
	Logs          []string  `json:"logs,omitempty"`
	CreatedAt     time.Time `json:"createdAt"`
	CompletedAt   time.Time `json:"completedAt,omitempty"`
}

type TemplateRecord struct {
	TenantID         string                `json:"-"`
	Build            *TemplateBuild        `json:"-"`
	TemplateID       string                `json:"templateId"`
	Name             string                `json:"name"`
	BaseImage        string                `json:"baseImage"`
	WarmupScript     string                `json:"warmupScript,omitempty"`
	Tier             string                `json:"tier"`
	PinInL1Tmpfs     bool                  `json:"pinInL1Tmpfs"`
	Phase            string                `json:"phase"`
	Version          int                   `json:"version"`
	Tags             map[string]string     `json:"tags,omitempty"`
	History          []TemplateBuildRecord `json:"history,omitempty"`
	BuildLogs        []string              `json:"buildLogs,omitempty"`
	GoldenSnapshotID string                `json:"goldenSnapshotId,omitempty"`
	StatusMessage    string                `json:"statusMessage,omitempty"`
	CreatedAt        time.Time             `json:"createdAt"`
	UpdatedAt        time.Time             `json:"updatedAt"`
}

type SnapshotRecord struct {
	ManifestDigest    string                            `json:"-"`
	CarrierTier       string                            `json:"-"`
	SourceExecutionID int64                             `json:"-"`
	EgressPolicy      *protocol.EgressPolicy            `json:"egressPolicy,omitempty"`
	SnapshotID        string                            `json:"snapshotId"`
	TenantID          string                            `json:"-"`
	Kind              protocol.SnapshotKind             `json:"kind"`
	TemplateID        string                            `json:"templateId,omitempty"`
	SourceSandboxID   string                            `json:"sourceSandboxId,omitempty"`
	ParentSnapshotID  string                            `json:"parentSnapshotId,omitempty"`
	BaseImage         string                            `json:"baseImage"`
	ManifestURI       string                            `json:"manifestUri"`
	OriginNodeID      string                            `json:"originNodeId"`
	OriginPeerAddr    string                            `json:"originPeerAddr,omitempty"`
	TotalMemoryBytes  int64                             `json:"totalMemoryBytes"`
	DirtyMemoryBytes  int64                             `json:"dirtyMemoryBytes"`
	DirtyChunks       int32                             `json:"dirtyChunks"`
	ReusedChunks      int32                             `json:"reusedChunks"`
	Superseded        bool                              `json:"superseded"`
	BootstrapToken    string                            `json:"bootstrapToken,omitempty"`
	Fingerprint       protocol.CompatibilityFingerprint `json:"fingerprint"`
	CreatedAt         time.Time                         `json:"createdAt"`
}

func (snap *SnapshotRecord) validateMetadata() error {
	if snap.SnapshotID == "" || snap.TenantID == "" || snap.SourceExecutionID <= 0 || snap.CarrierTier == "" || !protocol.ValidChunkHash(snap.ManifestDigest) || snap.SourceSandboxID == "" {
		return errors.New("snapshot requires an ID, tenant, source sandbox, positive source execution ID, carrier tier and valid manifest digest")
	}
	return nil
}

// ValidateManifest checks the page map and restore identity against the
// published catalog before recovery or garbage collection uses its object keys.
func (snap *SnapshotRecord) ValidateManifest(mf *protocol.SnapshotManifest) error {
	if mf == nil || mf.SchemaVersion != 1 || mf.SnapshotID != snap.SnapshotID ||
		mf.Kind != snap.Kind || mf.BaseImage != snap.BaseImage || mf.TemplateID != snap.TemplateID ||
		mf.ParentSnapshotID != snap.ParentSnapshotID || mf.BootstrapToken != snap.BootstrapToken ||
		mf.PagesImgTotalSize != snap.TotalMemoryBytes || mf.DirtyMemoryBytes != snap.DirtyMemoryBytes ||
		mf.DirtyChunkCount != snap.DirtyChunks || mf.ReusedChunkCount != snap.ReusedChunks {
		return fmt.Errorf("snapshot %s manifest and metadata disagree", snap.SnapshotID)
	}
	// Restore placement reads PostgreSQL while the worker reads the CAS
	// manifest. Verify the identity each will use before reading page data.
	if mf.IncludeMemory && !mf.Fingerprint.CompatibleWith(snap.Fingerprint) {
		return fmt.Errorf("snapshot %s has missing or conflicting memory restore fingerprints", snap.SnapshotID)
	}
	if !mf.IncludeMemory && !mf.Fingerprint.SameArchitecture(snap.Fingerprint) {
		return fmt.Errorf("snapshot %s has missing or conflicting filesystem architectures", snap.SnapshotID)
	}
	if err := mf.ValidateCheckpoint(); err != nil {
		return fmt.Errorf("snapshot %s: %w", snap.SnapshotID, err)
	}
	return mf.VerifyCheckpointDigest(snap.ManifestDigest)
}

type ActivationPlacement struct {
	RequireEgressPolicy bool                 `json:"requireEgressPolicy,omitempty"`
	Slot                protocol.CarrierSlot `json:"slot"`
	RestoreMode         string               `json:"restoreMode"`
}

// ForkReceipt identifies the branches even after a lost HTTP response.
type ForkReceipt struct {
	OperationID string   `json:"operationId"`
	RequestHash string   `json:"requestHash"`
	ChildIDs    []string `json:"childIds"`
}

type ForkChildConfig struct {
	EgressPolicy       *protocol.EgressPolicy `json:"egressPolicy,omitempty"`
	SandboxID          string                 `json:"sandboxId,omitempty"`
	EnvVars            map[string]string      `json:"envVars,omitempty"`
	Metadata           map[string]string      `json:"metadata,omitempty"`
	IdleTimeoutSeconds *int64                 `json:"idleTimeoutSeconds,omitempty"`
	CPUMillis          *int64                 `json:"cpuMillis,omitempty"`
	MemoryBytes        *int64                 `json:"memoryBytes,omitempty"`
	Volumes            []protocol.VolumeMount `json:"volumes,omitzero"`
}

type PendingFork struct {
	ForkReceipt
	RequestKey string            `json:"requestKey,omitempty"`
	SnapshotID string            `json:"snapshotId"`
	EnvVars    map[string]string `json:"envVars,omitempty"`
	Children   []ForkChildConfig `json:"children,omitempty"`
}

type SandboxRecord struct {
	EgressPolicy                *protocol.EgressPolicy `json:"egressPolicy,omitempty"`
	ArenaTier                   string                 `json:"arenaTier,omitempty"`
	RestoreViewCopiedBytes      *int64                 `json:"restoreViewCopiedBytes,omitempty"`
	CreateKey                   string                 `json:"createKey,omitempty"`
	CreateRequestHash           string                 `json:"createRequestHash,omitempty"`
	TenantID                    string                 `json:"tenantId"`
	PendingFork                 *PendingFork           `json:"pendingFork,omitempty"`
	ForkOperationID             string                 `json:"forkOperationId,omitempty"`
	PendingPlacement            *ActivationPlacement   `json:"pendingPlacement,omitempty"`
	FailureReason               string                 `json:"failureReason,omitempty"`
	SandboxID                   string                 `json:"sandboxId"`
	TemplateID                  string                 `json:"templateId,omitempty"`
	BaseImage                   string                 `json:"baseImage"`
	Tier                        string                 `json:"tier"`
	State                       SandboxState           `json:"state"`
	ExecutionID                 int64                  `json:"executionId"`
	LifecycleID                 string                 `json:"lifecycleId"`
	PendingSnapshotID           string                 `json:"pendingSnapshotId,omitempty"`
	PendingPersistentSnapshotID string                 `json:"pendingPersistentSnapshotId,omitempty"`
	ActiveSnapshotID            string                 `json:"activeSnapshotId,omitempty"`
	CurrentNodeID               string                 `json:"currentNodeId,omitempty"`
	OriginNodeID                string                 `json:"originNodeId,omitempty"`
	CurrentSlotID               string                 `json:"currentSlotId,omitempty"`
	PlacementWriter             string                 `json:"placementWriter,omitempty"`
	CarrierPodNamespace         string                 `json:"carrierPodNamespace,omitempty"`
	CarrierPodName              string                 `json:"carrierPodName,omitempty"`
	PodIP                       string                 `json:"podIp,omitempty"`
	PoolAllocation              string                 `json:"poolAllocation,omitempty"`
	RestoreMode                 string                 `json:"restoreMode,omitempty"`
	AccessToken                 string                 `json:"accessToken,omitempty"`
	BootstrapToken              string                 `json:"bootstrapToken,omitempty"`
	EnvVars                     map[string]string      `json:"envVars,omitempty"`
	Metadata                    map[string]string      `json:"metadata,omitempty"`
	Volumes                     []protocol.VolumeMount `json:"volumes,omitempty"`
	IdleTimeoutSeconds          int64                  `json:"idleTimeoutSeconds"`
	CPUMillis                   int64                  `json:"cpuMillis,omitempty"`
	MemoryBytes                 int64                  `json:"memoryBytes,omitempty"`
	AllowFilesystemOnlyFallback bool                   `json:"allowFilesystemOnlyFallback"`
	CreatedAt                   time.Time              `json:"createdAt"`
	UpdatedAt                   time.Time              `json:"updatedAt"`
}

type VolumeRecord struct {
	StorageID string            `json:"-"`
	TenantID  string            `json:"-"`
	VolumeID  string            `json:"volumeId"`
	Name      string            `json:"name,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	CreatedAt time.Time         `json:"createdAt"`
	UpdatedAt time.Time         `json:"updatedAt"`
}

type WebhookRecord struct {
	TenantID  string    `json:"-"`
	WebhookID string    `json:"webhookId"`
	URL       string    `json:"url"`
	Events    []string  `json:"events,omitempty"`
	Secret    string    `json:"-"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// WebhookEvent contains the immutable bytes shared by all matching subscriptions.
type WebhookEvent struct {
	ID, Type string
	Payload  []byte
}

// WebhookDelivery is a leased attempt. Generation fences acknowledgements from
// previous workers. Failures counts completed, unsuccessful HTTP attempts.
type WebhookDelivery struct {
	EventID, WebhookID string
	URL, Secret        string
	Payload            []byte
	Generation         int64
	Failures           int
}

// SandboxSources resolves the template and snapshot of a creation intent.
type SandboxSources interface {
	GetTemplate(ctx context.Context, templateID string) (*TemplateRecord, error)
	GetSnapshot(ctx context.Context, snapshotID string) (*SnapshotRecord, error)
}

type SandboxIntentBuilder func(SandboxSources) (*SandboxRecord, error)

// MetadataStore persists durable templates, snapshots, and sandbox lifecycles (PostgreSQL).
type MetadataStore interface {
	SandboxSources
	GetSandbox(ctx context.Context, sandboxID string) (*SandboxRecord, error)
	CreateSandboxFromSnapshot(ctx context.Context, build SandboxIntentBuilder) error
	Ping(context.Context) error
	Initialize(ctx context.Context) error

	CreateTemplate(ctx context.Context, tpl *TemplateRecord) error
	SaveTemplateBuild(ctx context.Context, tpl *TemplateRecord) error
	ListPendingTemplateIDs(ctx context.Context) ([]string, error)
	ListTemplates(ctx context.Context) ([]TemplateRecord, error)
	UpdateTemplate(ctx context.Context, tpl *TemplateRecord, event WebhookBuilder) error
	DeleteTemplate(ctx context.Context, templateID string) error

	// LockSnapshotSet lets publications overlap and excludes physical collection.
	LockSnapshotSet(ctx context.Context, exclusive bool) (release func(), err error)
	RetiredSnapshots(ctx context.Context, ids []string) ([]string, error)
	ClaimSnapshot(ctx context.Context, c SnapshotCapture) (published bool, err error)
	PublishSnapshot(ctx context.Context, c SnapshotCapture, snap *SnapshotRecord, event WebhookBuilder) error
	MarkSnapshotSuperseded(ctx context.Context, snapshotID string) error
	ListGCandidateSnapshots(ctx context.Context) ([]SnapshotRecord, error)
	ListAllSnapshots(ctx context.Context) ([]SnapshotRecord, error)
	UnpublishedSnapshot(ctx context.Context) (string, error)
	DeleteSnapshot(ctx context.Context, snapshotID string) error

	CreateSandbox(ctx context.Context, sbx *SandboxRecord) error
	ListSandboxes(ctx context.Context) ([]SandboxRecord, error)
	ListSandboxPage(ctx context.Context, q SandboxPageQuery) ([]SandboxRecord, string, error)
	SandboxNamesTaken(ctx context.Context, ids []string) (bool, error)
	CancelConflictingFork(ctx context.Context, sourceID, operationID string) error
	CommitFork(ctx context.Context, source *SandboxRecord, children []*SandboxRecord) error
	ListForkEventIntents(ctx context.Context) ([]ForkEventIntent, error)
	FinishForkEvent(ctx context.Context, operationID string, event WebhookBuilder) error
	GetForkReceipt(ctx context.Context, sourceID, requestKey string) (*ForkReceipt, error)
	SaveSandbox(ctx context.Context, sbx *SandboxRecord) error
	SaveSandboxWithEvent(ctx context.Context, sbx *SandboxRecord, event WebhookBuilder) error
	NodeActivating(ctx context.Context, nodeID string) (bool, error)
	ListSandboxesToSweep(ctx context.Context) ([]SandboxRecord, error)
	DeleteSandbox(ctx context.Context, sandboxID string) error
	DeleteSandboxWithEvent(ctx context.Context, sandboxID string, event WebhookEvent) (queued bool, err error)
	HasSandboxDeleteReceipt(ctx context.Context, sandboxID, tenant string) (bool, error)
	PruneSandboxDeleteReceipts(ctx context.Context) error

	CreateVolume(ctx context.Context, volume *VolumeRecord) error
	GetVolume(ctx context.Context, volumeID string) (*VolumeRecord, error)
	ListVolumes(ctx context.Context) ([]VolumeRecord, error)
	DeleteVolume(ctx context.Context, volume *VolumeRecord) error

	CreateWebhook(ctx context.Context, webhook *WebhookRecord) error
	GetWebhook(ctx context.Context, webhookID string) (*WebhookRecord, error)
	ListWebhooks(ctx context.Context) ([]WebhookRecord, error)
	DeleteWebhook(ctx context.Context, webhookID string) error

	EnqueueWebhookEvent(ctx context.Context, tenant, eventID, eventType string, payload []byte) (bool, error)
	ClaimWebhookDelivery(ctx context.Context, lease time.Duration) (*WebhookDelivery, error)
	// SettleWebhookDelivery removes the claimed delivery, or schedules a failed attempt when retryAfter is positive.
	SettleWebhookDelivery(ctx context.Context, delivery *WebhookDelivery, retryAfter time.Duration) error

	// TryLeader acquires a cluster-wide leader lock for background workers.
	// release must be called when the critical section ends. ok=false means another replica holds it.
	TryLeader(ctx context.Context, name string) (release func(), ok bool, err error)
}

const (
	AllocationWarm        = "WARM_POOL"
	AllocationDedicated   = "COLD_FALLBACK"
	AllocationAlternative = "COLD_REASSIGNED"
)

type SlotReservation struct {
	Writer     string               `json:"writer"`
	Slot       protocol.CarrierSlot `json:"slot"`
	Allocation string               `json:"allocation"`
}

type RuntimeCatalog interface {
	ObserveDeficit(ctx context.Context, node string, below bool) (time.Duration, error)
	EnablePoolDemand()
	PoolDemand(context.Context, string) (DemandWindow, error)
	WatchPool(ctx context.Context, notify func(string))
	PublishedSlots(ctx context.Context, ids []string) (map[string]bool, error)
	Close() error
	Ping(context.Context) error
	WriterID(context.Context) (string, error)
	LookupReservation(ctx context.Context, lifecycle string) (*SlotReservation, error)
	ReserveIdleSlot(ctx context.Context, nodeID, tier, lifecycle string) (*SlotReservation, error)
	ReserveColdAlternative(ctx context.Context, node, tier, lifecycle, expected string) (*SlotReservation, error)
	ReservePreferredIdleSlot(ctx context.Context, nodeID, tier, lifecycle, preferredID string) (*SlotReservation, error)
	ExpectColdCarrier(ctx context.Context, lifecycle, node, tier, slotID string, ttl time.Duration) error
	ColdRequests(ctx context.Context, node string) (int, error)
	ExpectedColdCarrier(ctx context.Context, lifecycle string) (string, error)
	FinishReservation(ctx context.Context, lifecycle string, returnUnused bool) error
	BeginNodeRecovery(context.Context, string) error
	ReportExecution(context.Context, protocol.RouteRecord, ExecutionReport) error
	ExecutionReport(context.Context, protocol.RouteRecord) (ExecutionReport, error)
	RegisterIdleSlot(ctx context.Context, slot protocol.CarrierSlot) error
	RegisterColdCarrier(ctx context.Context, slot protocol.CarrierSlot, lifecycle, writer string) (published bool, err error)
	RemoveIdleSlot(ctx context.Context, slot protocol.CarrierSlot) error
	ClaimIdleSlot(ctx context.Context, nodeID, tier string) (*protocol.CarrierSlot, error)
	ListIdleSlots(ctx context.Context, nodeID, tier string, limit int) ([]protocol.CarrierSlot, error)
	CountIdleSlots(ctx context.Context, nodeID, tier string) (int, error)

	PublishRoute(ctx context.Context, route protocol.RouteRecord) error
	GetRoute(ctx context.Context, sandboxID string) (*protocol.RouteRecord, error)
	DeleteRouteFenced(ctx context.Context, sandboxID string, executionID int64, slotID string) error

	AdmitRoute(ctx context.Context, sandboxID, requestID string) (*protocol.RouteRecord, error)
	RenewAdmission(ctx context.Context, sandboxID, requestID string) error
	FinishAdmission(ctx context.Context, sandboxID, requestID string, activeAt time.Time) error
	DrainRoute(ctx context.Context, route protocol.RouteRecord, placementWriter string) error

	TouchSandboxActive(ctx context.Context, sandboxID string, at time.Time) error
	GetLastActive(ctx context.Context, sandboxID string) (time.Time, bool, error)

	// AdjustInflight tracks gateway in-flight connections per sandbox (positive delta increments).
	AdjustInflight(ctx context.Context, sandboxID string, delta int64) (int64, error)
	Inflight(ctx context.Context, sandboxID string) (int64, error)

	UpsertNodeHeartbeat(ctx context.Context, hb protocol.NodeHeartbeat, ttl time.Duration) error
	GetNodeHeartbeat(ctx context.Context, node string) (*protocol.NodeHeartbeat, error)
	ListHealthyNodes(ctx context.Context) ([]protocol.NodeHeartbeat, error)

	SaveIdempotency(ctx context.Context, key string, statusCode int, body []byte, ttl time.Duration) error
	GetIdempotency(ctx context.Context, key string) (statusCode int, body []byte, ok bool, err error)
}
