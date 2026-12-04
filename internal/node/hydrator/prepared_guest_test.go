package hydrator

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestPreparedBundleRepairAfterInterruptedHandoff(t *testing.T) {
	for _, tc := range []string{"idle-tag", "bound-tag", "foreign-tag", "missing-tag", "missing-bundle"} {
		t.Run(tc, func(t *testing.T) {
			slot := protocol.CarrierSlot{NodeID: "worker", SlotID: "slot-c", PodUID: "uid-c"}
			view := &arena.ViewIdentity{Directory: arena.FileIdentity{Device: 1, Inode: 42}}
			record := preparedRecord{ContainerID: preparedIDPrefix + "case", Slot: slot, ViewPath: "/views/activation-pin-test", View: view}
			driver := &GVisorSandboxDriver{cfg: GVisorDriverConfig{BundlesDir: t.TempDir()}}
			svc := NewService(ServiceConfig{NodeID: slot.NodeID, ScratchDir: t.TempDir(), Driver: driver, Arena: &arena.Manager{}})
			if err := svc.rememberPreparedGuest(record); err != nil {
				t.Fatal(err)
			}
			want := record.idleIdentity()
			want.SandboxID = "sandbox"
			want.ExecutionID = 1
			want.LifecycleID = "life"
			owner := ownership{Slot: slot, ContainerID: record.ContainerID, ViewPath: record.ViewPath, View: view, SandboxID: want.SandboxID, LifecycleID: want.LifecycleID, ExecutionID: want.ExecutionID}
			dir := filepath.Join(driver.cfg.BundlesDir, record.ContainerID)
			path := filepath.Join(dir, "owner.json")
			initial := record.idleIdentity()
			if tc == "bound-tag" {
				initial = want
			}
			if tc == "foreign-tag" {
				initial = want
				initial.ExecutionID++
			}
			if tc != "missing-bundle" {
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
			}
			if tc != "missing-bundle" && tc != "missing-tag" {
				raw, _ := json.Marshal(initial)
				if err := os.WriteFile(path, raw, 0600); err != nil {
					t.Fatal(err)
				}
			}
			err := svc.recoverPreparedGuests(context.Background(), []ownership{owner})
			if tc == "foreign-tag" {
				if !errors.Is(err, errWrongOwner) {
					t.Fatalf("foreign owner: %v", err)
				}
				want = initial
			} else if err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(path)
			if tc == "missing-bundle" {
				if !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("lost bundle was reconstructed: %v", err)
				}
				return
			}
			var got bundleIdentity
			if err != nil || json.Unmarshal(raw, &got) != nil || got != want {
				t.Fatalf("bundle identity: %v %s", err, raw)
			}
		})
	}
}

func TestPreparedPoolHandsOffOnceAndHonorsCancelledWait(t *testing.T) {
	svc := NewService(ServiceConfig{ScratchDir: t.TempDir(), PreparedGuests: 1, PreparedSnapshotID: "snap"})
	p := svc.prepared
	slot := protocol.CarrierSlot{SlotID: "slot-a", PodUID: "uid", Tier: "default"}
	g := &preparedGuest{record: preparedRecord{Slot: slot}}
	p.putBack(g, false)
	hint, release := p.offer("snap", "default")
	if hint != slot.SlotID {
		t.Fatal(hint)
	}
	if second, done := p.offer("snap", "default"); second != "" {
		t.Fatal(second)
	} else {
		done()
	}
	release()
	claimed, err := p.take(context.Background(), slot.SlotID)
	if err != nil || claimed != g {
		t.Fatal(claimed, err)
	}
	again, err := p.take(context.Background(), slot.SlotID)
	if again != nil || err != nil {
		t.Fatal(again, err)
	}
	p.working[slot.SlotID] = &preparedJob{slot: slot, done: make(chan struct{})}
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if _, err = p.take(ctx, slot.SlotID); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestPreparedGuestMatchesExecutionShapeAndCarrierIdentity(t *testing.T) {
	slot := protocol.CarrierSlot{NodeID: "w", SlotID: "s", PodUID: "u", PodIP: "192.0.2.1", PodSandboxID: "cri", NetNSPath: "/netns/a"}
	g := preparedGuest{record: preparedRecord{Slot: slot}, templateID: "t", snapshotID: "golden", manifestDigest: "digest", baseImage: "image", bootstrapToken: "token"}
	req := protocol.ActivateSlotRequest{Slot: slot, TemplateID: "t", SnapshotID: "golden", ManifestDigest: "digest", BaseImage: "image", BootstrapToken: "token"}
	if !g.matches(&req, protocol.RestoreModeMemory) {
		t.Fatal("matching golden refused")
	}
	for name, change := range map[string]func(*protocol.ActivateSlotRequest){
		"pod UID":   func(x *protocol.ActivateSlotRequest) { x.Slot.PodUID = "replacement" },
		"CRI ID":    func(x *protocol.ActivateSlotRequest) { x.Slot.PodSandboxID = "other" },
		"network":   func(x *protocol.ActivateSlotRequest) { x.Slot.NetNSPath = "/netns/b" },
		"digest":    func(x *protocol.ActivateSlotRequest) { x.ManifestDigest = "other" },
		"image":     func(x *protocol.ActivateSlotRequest) { x.BaseImage = "other" },
		"template":  func(x *protocol.ActivateSlotRequest) { x.TemplateID = "other" },
		"bootstrap": func(x *protocol.ActivateSlotRequest) { x.BootstrapToken = "other" },
		"volume":    func(x *protocol.ActivateSlotRequest) { x.Volumes = []protocol.VolumeMount{{VolumeID: "v"}} },
		"quota":     func(x *protocol.ActivateSlotRequest) { x.CPUMillis = 500 },
	} {
		t.Run(name, func(t *testing.T) {
			different := req
			change(&different)
			if g.matches(&different, protocol.RestoreModeMemory) {
				t.Fatal("mismatching configuration accepted")
			}
		})
	}
	if g.matches(&req, protocol.RestoreModeFilesystemOnly) {
		t.Fatal("filesystem-only request claimed memory guest")
	}
}
