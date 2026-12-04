package store

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func toSnapshotKind(s string) protocol.SnapshotKind {
	return protocol.SnapshotKind(s)
}

// MemoryMetadataStore provides an in-memory transactional MetadataStore with 100% behavioral parity
// to PostgresMetadataStore for fast unit tests, e2e tests, and standalone dev clusters.
type MemoryMetadataStore struct {
	snapshotLocks  *semaphore.Weighted
	mu             sync.RWMutex
	templates      map[string]TemplateRecord
	snapshots      map[string]SnapshotRecord
	snapshotClaims map[string]snapshotClaim
	sandboxes      map[string]SandboxRecord
	volumes        map[string]VolumeRecord
	deliveries     map[[2]string]*queuedWebhook
	webhooks       map[string]WebhookRecord
	deleteReceipts map[[2]string]time.Time
	forkEvents     map[string]ForkEventIntent
	forkReceipts   map[[2]string]ForkReceipt
	leaders        map[string]bool
}

func NewMemoryMetadataStore() *MemoryMetadataStore {
	return &MemoryMetadataStore{
		snapshotLocks:  semaphore.NewWeighted(snapshotLockCapacity),
		templates:      make(map[string]TemplateRecord),
		snapshots:      make(map[string]SnapshotRecord),
		snapshotClaims: make(map[string]snapshotClaim),
		sandboxes:      make(map[string]SandboxRecord),
		volumes:        make(map[string]VolumeRecord),
		deliveries:     make(map[[2]string]*queuedWebhook),
		webhooks:       make(map[string]WebhookRecord),
		deleteReceipts: make(map[[2]string]time.Time),
		forkEvents:     make(map[string]ForkEventIntent),
		forkReceipts:   make(map[[2]string]ForkReceipt),
		leaders:        make(map[string]bool),
	}
}

func (*MemoryMetadataStore) Ping(ctx context.Context) error { return ctx.Err() }

func (m *MemoryMetadataStore) TryLeader(_ context.Context, name string) (func(), bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.leaders[name] {
		return func() {}, false, nil
	}
	m.leaders[name] = true
	return func() {
		m.mu.Lock()
		delete(m.leaders, name)
		m.mu.Unlock()
	}, true, nil
}

func (m *MemoryMetadataStore) Migrate(_ context.Context) error { return nil }

func (m *MemoryMetadataStore) CreateTemplate(_ context.Context, tpl *TemplateRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC().Truncate(time.Microsecond)
	if tpl.CreatedAt.IsZero() {
		tpl.CreatedAt = now
	}
	if tpl.Version == 0 {
		tpl.Version = 1
	}
	tpl.UpdatedAt = now
	if _, ok := m.templates[tpl.TemplateID]; ok {
		return ErrTransitionLocked
	}
	m.templates[tpl.TemplateID] = cloneTemplate(*tpl)
	return nil
}

func (m *MemoryMetadataStore) GetTemplate(_ context.Context, templateID string) (*TemplateRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.templates[templateID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := cloneTemplate(t)
	return &cp, nil
}

func cloneTemplate(t TemplateRecord) TemplateRecord {
	if t.Build != nil {
		b := *t.Build
		t.Build = &b
	}
	t.Tags = maps.Clone(t.Tags)
	t.History = slices.Clone(t.History)
	for i := range t.History {
		t.History[i].Logs = slices.Clone(t.History[i].Logs)
	}
	t.BuildLogs = slices.Clone(t.BuildLogs)
	return t
}

func (m *MemoryMetadataStore) SaveTemplateBuild(ctx context.Context, t *TemplateRecord) error {
	return m.UpdateTemplate(ctx, t, nil)
}

func (m *MemoryMetadataStore) UpdateTemplate(_ context.Context, t *TemplateRecord, event WebhookBuilder) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.templates[t.TemplateID]
	if !ok || current.TenantID != t.TenantID {
		return ErrNotFound
	}
	t.UpdatedAt = time.Now().UTC().Truncate(time.Microsecond)
	if err := m.buildWebhookLocked(current.TenantID, event); err != nil {
		return err
	}
	m.templates[t.TemplateID] = cloneTemplate(*t)
	return nil
}

func (m *MemoryMetadataStore) DeleteTemplate(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.templates[id]
	if !ok {
		return ErrNotFound
	}
	event, err := NewWebhookEvent("template.deleted", map[string]string{"templateId": id})
	if err != nil {
		return err
	}
	delete(m.templates, id)
	m.enqueueWebhookLocked(ownerID(current.TenantID), event)
	return nil
}

func (m *MemoryMetadataStore) ListPendingTemplateIDs(_ context.Context) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var ids []string
	for _, t := range m.templates {
		if t.Build != nil {
			ids = append(ids, t.TemplateID)
		}
	}
	return ids, nil
}

func (m *MemoryMetadataStore) ListTemplates(_ context.Context) ([]TemplateRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]TemplateRecord, 0, len(m.templates))
	for _, v := range m.templates {
		out = append(out, cloneTemplate(v))
	}
	return out, nil
}

const snapshotLockCapacity = 1 << 30

func (m *MemoryMetadataStore) LockSnapshotSet(ctx context.Context, exclusive bool) (func(), error) {
	weight := int64(1)
	if exclusive {
		weight = snapshotLockCapacity
	}
	if err := m.snapshotLocks.Acquire(ctx, weight); err != nil {
		return nil, err
	}
	return func() { m.snapshotLocks.Release(weight) }, nil
}

func (m *MemoryMetadataStore) CreateSnapshot(_ context.Context, snap *SnapshotRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.insertSnapshotLocked(snap, nil)
}

func (m *MemoryMetadataStore) insertSnapshotLocked(snap *SnapshotRecord, event WebhookBuilder) error {
	if snap.CreatedAt.IsZero() {
		snap.CreatedAt = time.Now().UTC().Truncate(time.Microsecond)
	}
	if _, exists := m.snapshots[snap.SnapshotID]; exists {
		return ErrSnapshotExists
	}
	snap.OwnerBound = snap.TenantID != ""
	if err := m.buildWebhookLocked(snap.TenantID, event); err != nil {
		return err
	}
	m.snapshots[snap.SnapshotID] = cloneSnapshot(*snap)
	return nil
}

func (m *MemoryMetadataStore) GetSnapshot(_ context.Context, snapshotID string) (*SnapshotRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.snapshots[snapshotID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := cloneSnapshot(s)
	return &cp, nil
}

func (m *MemoryMetadataStore) MarkSnapshotSuperseded(_ context.Context, snapshotID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.snapshots[snapshotID]; ok {
		s.Superseded = true
		m.snapshots[snapshotID] = s
	}
	return nil
}

func (m *MemoryMetadataStore) ListGCandidateSnapshots(_ context.Context) ([]SnapshotRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	referencedBySandbox := make(map[string]bool)
	for _, b := range m.sandboxes {
		if b.ActiveSnapshotID != "" {
			referencedBySandbox[b.ActiveSnapshotID] = true
		}
	}
	referencedAsParent := make(map[string]bool)
	for _, s := range m.snapshots {
		if s.ParentSnapshotID != "" {
			referencedAsParent[s.ParentSnapshotID] = true
		}
	}
	referencedByTemplate := make(map[string]bool)
	for _, t := range m.templates {
		if t.GoldenSnapshotID != "" {
			referencedByTemplate[t.GoldenSnapshotID] = true
		}
	}

	var out []SnapshotRecord
	for _, s := range m.snapshots {
		if s.Superseded && !referencedBySandbox[s.SnapshotID] && !referencedAsParent[s.SnapshotID] && !referencedByTemplate[s.SnapshotID] {
			out = append(out, cloneSnapshot(s))
		}
	}
	return out, nil
}

func (m *MemoryMetadataStore) UnpublishedSnapshot(_ context.Context) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, t := range m.templates {
		if t.Phase == TemplateCapturing && t.Build != nil {
			if _, ok := m.snapshots[t.Build.SnapshotID]; !ok {
				return t.Build.SnapshotID, nil
			}
		}
	}
	for _, sb := range m.sandboxes {
		for _, id := range []string{sb.PendingSnapshotID, sb.PendingPersistentSnapshotID} {
			if _, ok := m.snapshots[id]; id != "" && !ok {
				return id, nil
			}
		}
		if f := sb.PendingFork; f != nil {
			if _, ok := m.snapshots[f.SnapshotID]; !ok {
				return f.SnapshotID, nil
			}
		}
	}
	return "", nil
}

func (m *MemoryMetadataStore) ListAllSnapshots(_ context.Context) ([]SnapshotRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]SnapshotRecord, 0, len(m.snapshots))
	for _, s := range m.snapshots {
		out = append(out, cloneSnapshot(s))
	}
	return out, nil
}

func (m *MemoryMetadataStore) DeleteSnapshot(_ context.Context, snapshotID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.snapshots[snapshotID]; exists {
		if _, claimed := m.snapshotClaims[snapshotID]; !claimed {
			m.snapshotClaims[snapshotID] = snapshotClaim{published: true}
		}
		delete(m.snapshots, snapshotID)
	}
	return nil
}

func (m *MemoryMetadataStore) CreateSandboxFromSnapshot(ctx context.Context, build SandboxIntentBuilder) error {
	release, err := m.LockSnapshotSet(ctx, false)
	if err != nil {
		return err
	}
	defer release()
	sb, err := build(m)
	if err != nil {
		return err
	}
	return m.CreateSandbox(ctx, sb)
}

func (m *MemoryMetadataStore) CreateSandbox(_ context.Context, sbx *SandboxRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.sandboxes[sbx.SandboxID]; ok {
		return ErrSandboxExists
	}
	if sbx.CreateKey != "" {
		for _, existing := range m.sandboxes {
			if existing.CreateKey == sbx.CreateKey {
				return ErrSandboxExists
			}
		}
	}
	if err := m.checkVolumeOwners(sbx); err != nil {
		return err
	}
	m.insertSandbox(sbx)
	return nil
}
func (m *MemoryMetadataStore) insertSandbox(sbx *SandboxRecord) {
	now := time.Now().UTC()
	if sbx.CreatedAt.IsZero() {
		sbx.CreatedAt = now
	}
	sbx.UpdatedAt = now
	m.sandboxes[sbx.SandboxID] = cloneSandbox(*sbx)
}

func (m *MemoryMetadataStore) GetSandbox(_ context.Context, sandboxID string) (*SandboxRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.sandboxes[sandboxID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := cloneSandbox(s)
	return &cp, nil
}

func (m *MemoryMetadataStore) ListSandboxes(_ context.Context) ([]SandboxRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]SandboxRecord, 0, len(m.sandboxes))
	for _, sandbox := range m.sandboxes {
		out = append(out, cloneSandbox(sandbox))
	}
	slices.SortFunc(out, func(a, b SandboxRecord) int {
		if a.CreatedAt.After(b.CreatedAt) {
			return -1
		}
		if a.CreatedAt.Before(b.CreatedAt) {
			return 1
		}
		return strings.Compare(a.SandboxID, b.SandboxID)
	})
	return out, nil
}

func (m *MemoryMetadataStore) SaveSandbox(ctx context.Context, sbx *SandboxRecord) error {
	return m.SaveSandboxWithEvent(ctx, sbx, nil)
}

func (m *MemoryMetadataStore) SaveSandboxWithEvent(_ context.Context, sbx *SandboxRecord, event WebhookBuilder) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.sandboxes[sbx.SandboxID]; !exists {
		return ErrNotFound
	}
	if sbx.State != SandboxStateFailed && sbx.State != SandboxStateDeleting {
		if err := m.checkVolumeOwners(sbx); err != nil {
			return err
		}
	}
	sbx.UpdatedAt = time.Now().UTC()
	if err := m.buildWebhookLocked(sbx.TenantID, event); err != nil {
		return err
	}
	m.sandboxes[sbx.SandboxID] = cloneSandbox(*sbx)
	return nil
}

func (m *MemoryMetadataStore) GetForkReceipt(_ context.Context, sourceID, requestKey string) (*ForkReceipt, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.forkReceipts[[2]string{sourceID, requestKey}]
	if !ok {
		return nil, ErrNotFound
	}
	r.ChildIDs = slices.Clone(r.ChildIDs)
	return &r, nil
}

func (m *MemoryMetadataStore) CommitFork(_ context.Context, source *SandboxRecord, children []*SandboxRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	fork := source.PendingFork
	ids := make(map[string]bool, len(children))
	for _, child := range children {
		if _, ok := m.sandboxes[child.SandboxID]; ok || ids[child.SandboxID] {
			return ErrSandboxExists
		}
		if err := m.checkVolumeOwners(child); err != nil {
			return err
		}
		ids[child.SandboxID] = true
	}
	if _, ok := m.sandboxes[source.SandboxID]; !ok {
		return ErrNotFound
	}
	intent := forkEventIntent(source, children)
	if _, exists := m.forkEvents[intent.OperationID]; exists {
		return ErrTransitionLocked
	}
	m.forkEvents[intent.OperationID] = intent
	for _, child := range children {
		m.insertSandbox(child)
	}
	if fork.RequestKey != "" {
		r := fork.ForkReceipt
		r.ChildIDs = slices.Clone(r.ChildIDs)
		m.forkReceipts[[2]string{source.SandboxID, fork.RequestKey}] = r
	}
	if snap := m.snapshots[fork.SnapshotID]; snap.Kind == protocol.SnapshotKindLiveFork {
		snap.Superseded = true
		m.snapshots[snap.SnapshotID] = snap
	}
	updated := cloneSandbox(*source)
	updated.PendingFork = nil
	updated.UpdatedAt = time.Now().UTC()
	m.sandboxes[source.SandboxID] = updated
	return nil
}

func (m *MemoryMetadataStore) NodeActivating(_ context.Context, nodeID string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, s := range m.sandboxes {
		if (s.State == SandboxStateCreating || s.State == SandboxStateResuming) && s.PendingPlacement != nil && s.PendingPlacement.Slot.NodeID == nodeID {
			return true, nil
		}
	}
	for _, t := range m.templates {
		if t.Phase == "Starting" && t.Build != nil && t.Build.Slot.NodeID == nodeID {
			return true, nil
		}
	}
	return false, nil
}

func (m *MemoryMetadataStore) ListSandboxesToSweep(_ context.Context) ([]SandboxRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []SandboxRecord
	for _, s := range m.sandboxes {
		if s.State == SandboxStateDeleting || s.State == SandboxStateCreating || s.State == SandboxStateResuming || s.State == SandboxStateRunning || s.State == SandboxStateSuspending || (s.State == SandboxStateSuspended && (s.CurrentSlotID != "" || s.PendingFork != nil)) || (s.State == SandboxStateFailed && (s.CurrentSlotID != "" || s.PendingPlacement != nil)) {
			out = append(out, cloneSandbox(s))
		}
	}
	return out, nil
}

func (m *MemoryMetadataStore) DeleteSandbox(_ context.Context, sandboxID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deleteSandboxLocked(sandboxID)
	return nil
}

func (m *MemoryMetadataStore) DeleteSandboxWithEvent(_ context.Context, id string, event WebhookEvent) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tenant, ok := m.deleteSandboxLocked(id)
	if !ok {
		return false, nil
	}
	return m.enqueueWebhookLocked(tenant, event), nil
}

func (m *MemoryMetadataStore) deleteSandboxLocked(sandboxID string) (string, bool) {
	sb, ok := m.sandboxes[sandboxID]
	if !ok {
		return "", false
	}
	tenant := ownerID(sb.TenantID)
	m.deleteReceipts[[2]string{sandboxID, tenant}] = time.Now().Add(SandboxDeleteReceiptTTL)
	delete(m.sandboxes, sandboxID)
	for key := range m.forkReceipts {
		if key[0] == sandboxID {
			delete(m.forkReceipts, key)
		}
	}
	return tenant, true
}

func (m *MemoryMetadataStore) HasSandboxDeleteReceipt(_ context.Context, id, tenant string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.deleteReceipts[[2]string{id, ownerID(tenant)}].After(time.Now()), nil
}

func (m *MemoryMetadataStore) PruneSandboxDeleteReceipts(_ context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	maps.DeleteFunc(m.deleteReceipts, func(_ [2]string, until time.Time) bool { return !until.After(now) })
	return nil
}

func (m *MemoryMetadataStore) CreateVolume(_ context.Context, volume *VolumeRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.volumes[volume.VolumeID]; exists {
		return ErrVolumeExists
	}
	event, err := volume.prepareCreation()
	if err != nil {
		return err
	}
	m.volumes[volume.VolumeID] = cloneVolume(*volume)
	m.enqueueWebhookLocked(ownerID(volume.TenantID), event)
	return nil
}

func (m *MemoryMetadataStore) GetVolume(_ context.Context, volumeID string) (*VolumeRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	volume, ok := m.volumes[volumeID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := cloneVolume(volume)
	return &cp, nil
}

func (m *MemoryMetadataStore) ListVolumes(_ context.Context) ([]VolumeRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]VolumeRecord, 0, len(m.volumes))
	for _, volume := range m.volumes {
		out = append(out, cloneVolume(volume))
	}
	slices.SortFunc(out, func(a, b VolumeRecord) int {
		if a.CreatedAt.After(b.CreatedAt) {
			return -1
		}
		if a.CreatedAt.Before(b.CreatedAt) {
			return 1
		}
		return strings.Compare(a.VolumeID, b.VolumeID)
	})
	return out, nil
}

func (m *MemoryMetadataStore) DeleteVolume(_ context.Context, v *VolumeRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.volumes[v.VolumeID]
	if !ok || v.StorageID != current.StorageID || v.TenantID != current.TenantID {
		return ErrNotFound
	}
	for _, sb := range m.sandboxes {
		if sb.State != SandboxStateTerminated && slices.Contains(sb.volumeIDs(), v.VolumeID) {
			return ErrTransitionLocked
		}
	}
	event, err := v.deletionEvent()
	if err != nil {
		return err
	}
	delete(m.volumes, v.VolumeID)
	m.enqueueWebhookLocked(ownerID(current.TenantID), event)
	return nil
}

func cloneSnapshot(in SnapshotRecord) SnapshotRecord {
	in.EgressPolicy = in.EgressPolicy.Clone()
	return in
}

func cloneSandbox(in SandboxRecord) SandboxRecord {
	in.EgressPolicy = in.EgressPolicy.Clone()
	if in.RestoreViewCopiedBytes != nil {
		size := *in.RestoreViewCopiedBytes
		in.RestoreViewCopiedBytes = &size
	}
	if in.PendingFork != nil {
		f := *in.PendingFork
		f.ChildIDs = slices.Clone(f.ChildIDs)
		f.EnvVars = maps.Clone(f.EnvVars)
		f.Children = cloneForkChildren(f.Children)
		in.PendingFork = &f
	}
	if in.PendingPlacement != nil {
		p := *in.PendingPlacement
		in.PendingPlacement = &p
	}
	if in.EnvVars != nil {
		cp := make(map[string]string, len(in.EnvVars))
		for k, v := range in.EnvVars {
			cp[k] = v
		}
		in.EnvVars = cp
	}
	if in.Metadata != nil {
		in.Metadata = maps.Clone(in.Metadata)
	}
	if in.Volumes != nil {
		in.Volumes = slices.Clone(in.Volumes)
	}
	return in
}

func cloneForkChildren(children []ForkChildConfig) []ForkChildConfig {
	if children == nil {
		return nil
	}
	out := make([]ForkChildConfig, len(children))
	for i, child := range children {
		out[i] = child
		out[i].EgressPolicy = child.EgressPolicy.Clone()
		out[i].EnvVars = maps.Clone(child.EnvVars)
		out[i].Metadata = maps.Clone(child.Metadata)
		out[i].Volumes = slices.Clone(child.Volumes)
		if child.IdleTimeoutSeconds != nil {
			value := *child.IdleTimeoutSeconds
			out[i].IdleTimeoutSeconds = &value
		}
		if child.CPUMillis != nil {
			value := *child.CPUMillis
			out[i].CPUMillis = &value
		}
		if child.MemoryBytes != nil {
			value := *child.MemoryBytes
			out[i].MemoryBytes = &value
		}
	}
	return out
}

func cloneVolume(in VolumeRecord) VolumeRecord {
	in.Metadata = maps.Clone(in.Metadata)
	return in
}

func cloneWebhook(in WebhookRecord) WebhookRecord {
	in.Events = slices.Clone(in.Events)
	return in
}

func (m *MemoryMetadataStore) CreateWebhook(_ context.Context, webhook *WebhookRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.webhooks[webhook.WebhookID]; exists {
		return ErrTransitionLocked
	}
	now := time.Now().UTC()
	if webhook.CreatedAt.IsZero() {
		webhook.CreatedAt = now
	}
	webhook.UpdatedAt = now
	m.webhooks[webhook.WebhookID] = cloneWebhook(*webhook)
	return nil
}

func (m *MemoryMetadataStore) GetWebhook(_ context.Context, webhookID string) (*WebhookRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	webhook, ok := m.webhooks[webhookID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := cloneWebhook(webhook)
	return &cp, nil
}

func (m *MemoryMetadataStore) ListWebhooks(_ context.Context) ([]WebhookRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]WebhookRecord, 0, len(m.webhooks))
	for _, webhook := range m.webhooks {
		out = append(out, cloneWebhook(webhook))
	}
	slices.SortFunc(out, func(a, b WebhookRecord) int {
		return strings.Compare(a.WebhookID, b.WebhookID)
	})
	return out, nil
}

func (m *MemoryMetadataStore) DeleteWebhook(_ context.Context, webhookID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.webhooks[webhookID]; !exists {
		return ErrNotFound
	}
	delete(m.webhooks, webhookID)
	for key := range m.deliveries {
		if key[0] == webhookID {
			delete(m.deliveries, key)
		}
	}
	return nil
}

// MemoryRuntimeCatalog implements RuntimeCatalog with identical atomic fencing semantics to Redis Lua scripts.
type MemoryRuntimeCatalog struct {
	usedSlots    map[string]string
	reservations map[string]SlotReservation
	expectedCold map[string]coldCarrierExpectation
	reports      map[string]timedReport
	mu           sync.Mutex
	idlePools    map[string][]protocol.CarrierSlot
	routes       map[string]protocol.RouteRecord
	activeAt     map[string]time.Time
	inflight     map[string]int64
	admissions   map[string]map[string]time.Time
	nodes        map[string]nodeEntry
	idempotency  map[string]idempEntry
}

type nodeEntry struct {
	hb      protocol.NodeHeartbeat
	expires time.Time
}

type coldCarrierExpectation struct {
	slotID  string
	expires time.Time
}

type idempEntry struct {
	status  int
	body    []byte
	expires time.Time
}

func (*MemoryRuntimeCatalog) Close() error { return nil }

func (*MemoryRuntimeCatalog) Ping(ctx context.Context) error { return ctx.Err() }

const memoryWriter = "memory"

func (*MemoryRuntimeCatalog) WriterID(ctx context.Context) (string, error) {
	return memoryWriter, ctx.Err()
}

func NewMemoryRuntimeCatalog() *MemoryRuntimeCatalog {
	return &MemoryRuntimeCatalog{
		reservations: make(map[string]SlotReservation),
		expectedCold: make(map[string]coldCarrierExpectation),
		usedSlots:    make(map[string]string),
		reports:      make(map[string]timedReport),
		idlePools:    make(map[string][]protocol.CarrierSlot),
		routes:       make(map[string]protocol.RouteRecord),
		activeAt:     make(map[string]time.Time),
		inflight:     make(map[string]int64),
		admissions:   make(map[string]map[string]time.Time),
		nodes:        make(map[string]nodeEntry),
		idempotency:  make(map[string]idempEntry),
	}
}

func (c *MemoryRuntimeCatalog) RegisterIdleSlot(ctx context.Context, slot protocol.CarrierSlot) error {
	_, err := c.RegisterColdCarrier(ctx, slot, "", memoryWriter)
	return err
}

func (c *MemoryRuntimeCatalog) ExpectColdCarrier(_ context.Context, life, slotID string, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	for key, expected := range c.expectedCold {
		if !now.Before(expected.expires) {
			delete(c.expectedCold, key)
		}
	}
	c.expectedCold[life] = coldCarrierExpectation{slotID: slotID, expires: now.Add(ttl)}
	return nil
}

func (c *MemoryRuntimeCatalog) ExpectedColdCarrier(_ context.Context, life string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	expected := c.expectedCold[life]
	if time.Now().Before(expected.expires) {
		return expected.slotID, nil
	}
	return "", nil
}

func (c *MemoryRuntimeCatalog) RegisterColdCarrier(_ context.Context, slot protocol.CarrierSlot, life, writer string) (bool, error) {
	if writer != memoryWriter {
		return false, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if slot.Tier == "" {
		slot.Tier = protocol.DefaultCarrierTier
	}
	k := protocol.IdlePoolKey(slot.NodeID, slot.Tier)
	if _, used := c.usedSlots[slot.SlotID]; used {
		return false, nil
	}
	expected := c.expectedCold[life]
	if _, reserved := c.reservations[life]; life != "" && expected.slotID == slot.SlotID && time.Now().Before(expected.expires) && !reserved {
		c.usedSlots[slot.SlotID] = life
		c.reservations[life] = SlotReservation{Slot: slot, Cold: true, Writer: memoryWriter}
		delete(c.expectedCold, life)
		for i, idle := range c.idlePools[k] {
			if idle.SlotID == slot.SlotID {
				c.idlePools[k] = slices.Delete(c.idlePools[k], i, i+1)
				break
			}
		}
		return true, nil
	}
	if slot.NetworkReadyOnly {
		return false, nil
	}
	for i, prior := range c.idlePools[k] {
		if prior.SlotID == slot.SlotID {
			c.idlePools[k][i] = slot
			return true, nil
		}
	}
	c.idlePools[k] = append(c.idlePools[k], slot)
	return true, nil
}

func (c *MemoryRuntimeCatalog) RemoveIdleSlot(_ context.Context, slot protocol.CarrierSlot) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if slot.Tier == "" {
		slot.Tier = protocol.DefaultCarrierTier
	}
	k := protocol.IdlePoolKey(slot.NodeID, slot.Tier)
	list := c.idlePools[k]
	filtered := list[:0]
	for _, s := range list {
		if s.SlotID != slot.SlotID || s.PodUID != slot.PodUID || s.PodSandboxID != slot.PodSandboxID {
			filtered = append(filtered, s)
		}
	}
	c.idlePools[k] = filtered
	return nil
}

func (c *MemoryRuntimeCatalog) ClaimIdleSlot(ctx context.Context, nodeID, tier string) (*protocol.CarrierSlot, error) {
	r, err := c.ReserveIdleSlot(ctx, nodeID, tier, "", false)
	if err != nil {
		return nil, err
	}
	return &r.Slot, nil
}

func (c *MemoryRuntimeCatalog) FinishReservation(_ context.Context, life string, returnUnused bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.expectedCold, life)
	r, ok := c.reservations[life]
	if ok && returnUnused && c.usedSlots[r.Slot.SlotID] == life {
		delete(c.usedSlots, r.Slot.SlotID)
		if !r.Slot.NetworkReadyOnly {
			k := protocol.IdlePoolKey(r.Slot.NodeID, r.Slot.Tier)
			c.idlePools[k] = append(c.idlePools[k], r.Slot)
		}
	}
	delete(c.reservations, life)
	return nil
}

func (c *MemoryRuntimeCatalog) LookupReservation(_ context.Context, life string) (*SlotReservation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.reservations[life]
	if !ok {
		return nil, nil
	}
	return &r, nil
}

func (c *MemoryRuntimeCatalog) ReservePreferredIdleSlot(ctx context.Context, nodeID, tier, life, preferredID string) (*SlotReservation, error) {
	return c.reserveIdleSlot(ctx, nodeID, tier, life, false, preferredID)
}
func (c *MemoryRuntimeCatalog) ReserveIdleSlot(ctx context.Context, nodeID, tier, life string, cold bool) (*SlotReservation, error) {
	return c.reserveIdleSlot(ctx, nodeID, tier, life, cold, "")
}
func (c *MemoryRuntimeCatalog) reserveIdleSlot(ctx context.Context, nodeID, tier, life string, cold bool, preferredID string) (*SlotReservation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r, ok := c.reservations[life]; ok {
		return &r, nil
	}
	if tier == "" {
		tier = protocol.DefaultCarrierTier
	}
	k := protocol.IdlePoolKey(nodeID, tier)
	list := c.idlePools[k]
	if len(list) == 0 {
		return nil, ErrNoIdleCarrierSlot
	}
	last := len(list) - 1
	if preferredID != "" {
		for i := range list {
			if list[i].SlotID == preferredID {
				list[i], list[last] = list[last], list[i]
				break
			}
		}
	}
	slot := list[last]
	c.idlePools[k] = list[:last]
	c.usedSlots[slot.SlotID] = life
	r := SlotReservation{Slot: slot, Cold: cold, Writer: memoryWriter}
	if life != "" {
		c.reservations[life] = r
	}
	return &r, nil
}

func (c *MemoryRuntimeCatalog) CountIdleSlots(_ context.Context, nodeID, tier string) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if tier == "" {
		tier = protocol.DefaultCarrierTier
	}
	return len(c.idlePools[protocol.IdlePoolKey(nodeID, tier)]), nil
}

func (c *MemoryRuntimeCatalog) PublishRoute(_ context.Context, route protocol.RouteRecord) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	route.OwnerKey = OwnerKey(route)
	if !c.canPublishLocked(route) {
		return ErrStaleExecutionFence
	}
	if cur, ok := c.routes[route.SandboxID]; ok {
		if cur.ExecutionID > route.ExecutionID || (cur.ExecutionID == route.ExecutionID && (cur.NodeID != route.NodeID || cur.SlotID != route.SlotID || cur.LifecycleID != route.LifecycleID)) {
			return ErrStaleExecutionFence
		}
	}
	c.routes[route.SandboxID] = route
	return nil
}

func (c *MemoryRuntimeCatalog) GetRoute(_ context.Context, sandboxID string) (*protocol.RouteRecord, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.routes[sandboxID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := r
	return &cp, nil
}

func (c *MemoryRuntimeCatalog) DeleteRouteFenced(_ context.Context, sandboxID string, executionID int64, slotID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.routes[sandboxID]; ok && (cur.ExecutionID != executionID || cur.SlotID != slotID) {
		return ErrStaleExecutionFence
	}
	delete(c.routes, sandboxID)
	return nil
}

func (c *MemoryRuntimeCatalog) AdmitRoute(_ context.Context, id, requestID string) (*protocol.RouteRecord, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.routes[id]
	if !ok || !c.canPublishLocked(r) {
		return nil, ErrNotFound
	}
	if c.admissions[id] == nil {
		c.admissions[id] = make(map[string]time.Time)
	}
	c.admissions[id][requestID] = time.Now().Add(AdmissionTTL)
	return &r, nil
}

func (c *MemoryRuntimeCatalog) RenewAdmission(_ context.Context, id, requestID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.routes[id]
	if !ok || !c.canPublishLocked(r) || !time.Now().Before(c.admissions[id][requestID]) {
		return ErrNotFound
	}
	c.admissions[id][requestID] = time.Now().Add(AdmissionTTL)
	return nil
}
func (c *MemoryRuntimeCatalog) FinishAdmission(_ context.Context, id, requestID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.admissions[id], requestID)
	if len(c.admissions[id]) == 0 {
		delete(c.admissions, id)
	}
	return nil
}
func (c *MemoryRuntimeCatalog) inflightLocked(id string) int64 {
	now := time.Now()
	for key, expires := range c.admissions[id] {
		if !now.Before(expires) {
			delete(c.admissions[id], key)
		}
	}
	return c.inflight[id] + int64(len(c.admissions[id]))
}

func (c *MemoryRuntimeCatalog) DrainRoute(_ context.Context, r protocol.RouteRecord, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.routes[r.SandboxID]; ok && (cur.SlotID != r.SlotID || cur.ExecutionID != r.ExecutionID || (r.LifecycleID != "" && cur.LifecycleID != r.LifecycleID)) {
		return ErrStaleExecutionFence
	}
	if c.inflightLocked(r.SandboxID) > 0 {
		return ErrTransitionLocked
	}
	delete(c.routes, r.SandboxID)
	return nil
}

func (c *MemoryRuntimeCatalog) TouchSandboxActive(_ context.Context, sandboxID string, at time.Time) error {
	c.mu.Lock()
	c.activeAt[sandboxID] = at
	c.mu.Unlock()
	return nil
}

func (c *MemoryRuntimeCatalog) AdjustInflight(_ context.Context, sandboxID string, delta int64) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.inflight[sandboxID] + delta
	if n <= 0 {
		delete(c.inflight, sandboxID)
		return 0, nil
	}
	c.inflight[sandboxID] = n
	return n, nil
}

func (c *MemoryRuntimeCatalog) Inflight(_ context.Context, sandboxID string) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inflightLocked(sandboxID), nil
}

func (c *MemoryRuntimeCatalog) GetLastActive(_ context.Context, sandboxID string) (time.Time, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.activeAt[sandboxID]
	return t, ok, nil
}

func (c *MemoryRuntimeCatalog) UpsertNodeHeartbeat(_ context.Context, hb protocol.NodeHeartbeat, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	hb.UpdatedAt = time.Now().UTC()
	c.nodes[hb.NodeID] = nodeEntry{hb: hb, expires: time.Now().Add(ttl)}
	return nil
}

func (c *MemoryRuntimeCatalog) GetNodeHeartbeat(_ context.Context, node string) (*protocol.NodeHeartbeat, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.nodes[node]
	if !ok || !time.Now().Before(e.expires) {
		delete(c.nodes, node)
		return nil, ErrNotFound
	}
	return &e.hb, nil
}

func (c *MemoryRuntimeCatalog) ListHealthyNodes(_ context.Context) ([]protocol.NodeHeartbeat, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	var out []protocol.NodeHeartbeat
	for id, e := range c.nodes {
		if now.After(e.expires) {
			delete(c.nodes, id)
			continue
		}
		out = append(out, e.hb)
	}
	return out, nil
}

func (c *MemoryRuntimeCatalog) SaveIdempotency(_ context.Context, key string, statusCode int, body []byte, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.idempotency[key] = idempEntry{status: statusCode, body: append([]byte(nil), body...), expires: time.Now().Add(ttl)}
	return nil
}

func (c *MemoryRuntimeCatalog) GetIdempotency(_ context.Context, key string) (int, []byte, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.idempotency[key]
	if !ok || time.Now().After(e.expires) {
		delete(c.idempotency, key)
		return 0, nil, false, nil
	}
	return e.status, append([]byte(nil), e.body...), true, nil
}

func (c *MemoryRuntimeCatalog) ListIdleSlots(_ context.Context, nodeID, tier string, limit int) ([]protocol.CarrierSlot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pool := c.idlePools[protocol.IdlePoolKey(nodeID, tier)]
	if limit <= 0 {
		return nil, nil
	}
	return slices.Clone(pool[:min(len(pool), limit)]), nil
}
