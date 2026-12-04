package hydrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func (s *Service) preparedJournal() ownershipJournal {
	return ownershipJournal(filepath.Join(s.cfg.ScratchDir, "prepared-guests"))
}

func (s *Service) rememberPreparedGuest(g preparedRecord) error {
	j := s.preparedJournal()
	if err := os.Mkdir(string(j), 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	} else if err == nil {
		if err := syncDirectory(s.cfg.ScratchDir); err != nil {
			return err
		}
	}
	return j.persist(filepath.Join(string(j), g.ContainerID+".json"), g, true)
}

func (s *Service) forgetPreparedGuest(cid string) error {
	dir := string(s.preparedJournal())
	if err := os.Remove(filepath.Join(dir, cid+".json")); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return syncDirectory(dir)
}

func (g preparedRecord) idleIdentity() bundleIdentity {
	return bundleIdentity{ContainerID: g.ContainerID, SlotID: g.Slot.SlotID, PodUID: g.Slot.PodUID, ViewPath: g.ViewPath}
}

func (d *GVisorSandboxDriver) bindPreparedIdentity(g preparedRecord, dest bundleIdentity) error {
	dir := filepath.Join(d.cfg.BundlesDir, g.ContainerID)
	path := filepath.Join(dir, "owner.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var current bundleIdentity
	if err := json.Unmarshal(raw, &current); err != nil {
		return err
	}
	if current == dest {
		return nil
	}
	if current != g.idleIdentity() {
		return errWrongOwner
	}
	// Both the idle receipt and execution ownership are already durable. The
	// bundle tag is derived from them, and is repaired at worker startup.
	f, err := os.CreateTemp(dir, ".prepared-owner-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := errors.Join(json.NewEncoder(f).Encode(dest), f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func (s *Service) recoverPreparedGuests(ctx context.Context, claims []ownership) error {
	dir := string(s.preparedJournal())
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	live := make(map[string]ownership, len(claims))
	for _, o := range claims {
		live[o.ContainerID] = o
	}
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		var g preparedRecord
		raw, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return err
		}
		if err = json.Unmarshal(raw, &g); err != nil {
			return err
		}
		if !validInstanceID(g.ContainerID) || !strings.HasPrefix(g.ContainerID, preparedIDPrefix) || entry.Name() != g.ContainerID+".json" ||
			g.Slot.NodeID != s.cfg.NodeID || g.Slot.SlotID == "" || g.Slot.PodUID == "" ||
			g.View == nil || !strings.HasPrefix(filepath.Base(g.ViewPath), "activation-pin-") {
			return fmt.Errorf("invalid prepared guest receipt %q", entry.Name())
		}
		d, ok := s.cfg.Driver.(*GVisorSandboxDriver)
		if !ok || s.cfg.Arena == nil {
			return errors.New("prepared guest recovery requires standalone runtime and arena")
		}
		if o, ok := live[g.ContainerID]; ok {
			if o.Slot.SlotID != g.Slot.SlotID || o.Slot.PodUID != g.Slot.PodUID || o.ViewPath != g.ViewPath || o.View == nil || *o.View != *g.View {
				return errWrongOwner
			}
			dest := g.idleIdentity()
			dest.SandboxID, dest.LifecycleID, dest.ExecutionID = o.SandboxID, o.LifecycleID, o.ExecutionID
			err := d.bindPreparedIdentity(g, dest)
			if errors.Is(err, os.ErrNotExist) {
				// A power loss can leave the bundle with neither side of the
				// tag rename. Both durable owners verified above identify it.
				// Create exclusively; never recreate a torn-down bundle.
				bundle := filepath.Join(d.cfg.BundlesDir, g.ContainerID)
				err = ownershipJournal(bundle).persist(filepath.Join(bundle, "owner.json"), dest, true)
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			continue
		}
		// A matching idle receipt may predate the initial bundle write. A
		// different persisted owner must never be torn down on its behalf.
		path := filepath.Join(d.cfg.BundlesDir, g.ContainerID, "owner.json")
		raw, err = os.ReadFile(path)
		if err == nil {
			var current bundleIdentity
			if err = json.Unmarshal(raw, &current); err != nil {
				return err
			}
			if current != g.idleIdentity() {
				return errWrongOwner
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := s.discardPreparedGuest(ctx, &preparedGuest{record: g}); err != nil {
			return err
		}
	}
	return nil
}
