package hydrator

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/kontinue-sh/kontinue/internal/egress"
	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

const preparedIDPrefix = "kt-prepared-"

type preparedRecord struct {
	ContainerID string
	Slot        protocol.CarrierSlot
	ViewPath    string
	View        *arena.ViewIdentity
}

type preparedGuest struct {
	record                                 preparedRecord
	snapshotID, manifestDigest, templateID string
	baseImage, bootstrapToken, endpoint    string
	network                                *os.File
	offered, retired                       bool
}

func (g *preparedGuest) closeNetwork() {
	if g.network != nil {
		_ = g.network.Close()
		g.network = nil
	}
}

func (g *preparedGuest) matches(req *protocol.ActivateSlotRequest, mode string) bool {
	slot := g.record.Slot
	return !g.retired && mode == protocol.RestoreModeMemory &&
		g.snapshotID == req.SnapshotID && g.manifestDigest == req.ManifestDigest &&
		(req.TemplateID == "" || g.templateID == req.TemplateID) &&
		slot.NodeID == req.Slot.NodeID && slot.SlotID == req.Slot.SlotID &&
		slot.PodUID == req.Slot.PodUID && slot.PodSandboxID == req.Slot.PodSandboxID &&
		slot.PodIP == req.Slot.PodIP && slot.NetNSPath == req.Slot.NetNSPath &&
		len(req.Volumes) == 0 && req.CPUMillis == 0 && req.MemoryBytes == 0 &&
		(req.BaseImage == "" || g.baseImage == req.BaseImage) && (req.BootstrapToken == "" || g.bootstrapToken == req.BootstrapToken)
}

func (s *Service) buildPreparedGuest(ctx context.Context, slot protocol.CarrierSlot) (*preparedGuest, error) {
	d, ok := s.cfg.Driver.(*GVisorSandboxDriver)
	if !ok || d.cfg.EgressPolicy == nil || s.cfg.Carriers == nil || s.cfg.Arena == nil {
		return nil, errors.New("prepared guests require CRI, a local arena and protected standalone activation")
	}
	if err := s.confirmCarrier(ctx, slot); err != nil {
		return nil, err
	}
	mf, err := s.cfg.Arena.ResolvePublishedManifest(ctx, s.cfg.PreparedSnapshotID, s.cfg.PreparedManifestDigest)
	if err != nil {
		return nil, err
	}
	if mf.Kind != protocol.SnapshotKindGoldenTemplate || mf.TemplateID == "" || !mf.IncludeMemory ||
		!mf.Fingerprint.CompatibleWith(s.cfg.Fingerprint) || mf.BootstrapToken == "" {
		return nil, errors.New("incompatible golden memory snapshot")
	}
	// Block new outbound connections before starting any code in the guest.
	policy, err := egress.Parse([]byte(`{"allow":[]}`))
	if err != nil {
		return nil, err
	}
	rules, err := policy.RulesForExecution("prepared", nil)
	if err != nil {
		return nil, err
	}
	network, err := egress.Install(ctx, slot.NetNSPath, slot.PodIP, rules, d.cfg.UseHostNsenter)
	if err != nil {
		return nil, err
	}
	dir, view, err := s.cfg.Arena.StagePinnedActivation(ctx, mf)
	if err != nil || dir == "" {
		_ = network.Close()
		if err == nil {
			err = errors.New("golden snapshot is not pinned on this worker")
		}
		return nil, err
	}
	g := &preparedGuest{
		record:     preparedRecord{ContainerID: preparedIDPrefix + rand.Text(), Slot: slot, ViewPath: dir, View: view},
		snapshotID: mf.SnapshotID, manifestDigest: s.cfg.PreparedManifestDigest, templateID: mf.TemplateID,
		baseImage: mf.BaseImage, bootstrapToken: mf.BootstrapToken, network: network,
	}
	// Persist the idle owner before starting native restore. Its receipt survives
	// handoff until the execution releases both the runtime and its view.
	if err = s.rememberPreparedGuest(g.record); err != nil {
		g.closeNetwork()
		return nil, errors.Join(err, s.cfg.Arena.ReleaseView(dir))
	}
	_, g.endpoint, err = d.SwapAndStartSandboxContainer(ctx, SwapContainerOptions{
		ContainerID: g.record.ContainerID, Slot: slot, BaseImage: g.baseImage,
		BootstrapToken: g.bootstrapToken, RestoreMode: protocol.RestoreModeMemory,
		RestoreViewDir: dir, pinnedNetwork: network,
	})
	if err == nil {
		err = s.checkPreparedHealth(ctx, g.endpoint)
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if cleanErr := s.discardPreparedGuest(cleanup, g); cleanErr != nil {
			g.retired = true
			return g, errors.Join(err, cleanErr)
		}
		return nil, err
	}
	return g, nil
}

func (s *Service) checkPreparedHealth(ctx context.Context, endpoint string) error {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for {
		health, err := s.cfg.KtdClient.Health(ctx, endpoint, "")
		if err == nil {
			if !health.Healthy || !health.Frozen {
				return errors.New("prepared guest failed frozen health check")
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("prepared guest health: %w", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (s *Service) discardPreparedGuest(ctx context.Context, g *preparedGuest) error {
	if err := s.cfg.Driver.StopSandboxContainer(ctx, g.record.Slot, g.record.ContainerID); err != nil {
		return err
	}
	g.closeNetwork()
	if err := s.cfg.Arena.ConfirmReleaseView(filepath.Base(g.record.ViewPath), g.record.ViewPath, g.record.View); err != nil {
		return err
	}
	return s.forgetPreparedGuest(g.record.ContainerID)
}

func (d *GVisorSandboxDriver) bindPreparedGuest(g *preparedGuest, opts SwapContainerOptions) (string, string, error) {
	if opts.pinnedNetwork == nil || g.network == nil {
		return "", "", errors.New("prepared activation requires an installed execution policy")
	}
	prev, err := g.network.Stat()
	if err != nil {
		return "", "", err
	}
	curr, err := opts.pinnedNetwork.Stat()
	if err != nil {
		return "", "", err
	}
	if !os.SameFile(prev, curr) {
		return "", "", errors.New("prepared guest network namespace changed")
	}
	dest := bundleIdentity{ContainerID: g.record.ContainerID, SlotID: opts.Slot.SlotID, PodUID: opts.Slot.PodUID, ViewPath: g.record.ViewPath,
		SandboxID: opts.SandboxID, ExecutionID: opts.ExecutionID, LifecycleID: opts.LifecycleID}
	if err := d.bindPreparedIdentity(g.record, dest); err != nil {
		return "", "", err
	}
	return g.record.ContainerID, g.endpoint, nil
}
