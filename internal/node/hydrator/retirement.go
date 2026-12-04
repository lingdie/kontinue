package hydrator

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func (j ownershipJournal) retirement(uid string) string {
	return filepath.Join(string(j), fmt.Sprintf("%x.retired", sha256.Sum256([]byte(uid))))
}

func (j ownershipJournal) podRetired(uid string) (bool, error) {
	if uid == "" {
		return false, nil
	}
	_, err := os.Stat(j.retirement(uid))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (j ownershipJournal) fenceReceipt(receipt *protocol.ReleaseSlotResponse) error {
	if !receipt.Tainted || receipt.PodUID == "" {
		return nil
	}
	retired, err := j.podRetired(receipt.PodUID)
	if err != nil || retired {
		return err
	}
	return j.persist(j.retirement(receipt.PodUID), receipt.PodUID, false)
}

// A positive deletion receipt may be retried after the daemon restarts.
// Fence this exact Pod UID before handing that authority to the API.
func (j ownershipJournal) recordRelease(path string, receipt *protocol.ReleaseSlotResponse) error {
	if err := os.Mkdir(string(j), 0700); err == nil {
		if err := syncDirectory(filepath.Dir(string(j))); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrExist) {
		return err
	}
	if err := j.fenceReceipt(receipt); err != nil {
		return err
	}
	return j.persist(path, receipt, false)
}

// Hold s.mu across the ownership check and receipt publication. A pending
// activation can be cancelled before its first worker RPC reaches this node.
func (s *Service) releaseUnowned(req *protocol.ReleaseSlotRequest, current *activeSlotState) (*protocol.ReleaseSlotResponse, error) {
	receipt, err := s.journal.previousRelease(req)
	if err != nil {
		return nil, err
	}
	if receipt.Released {
		if current != nil && (current.Slot.PodUID == "" || current.Slot.PodUID == receipt.PodUID) {
			return &protocol.ReleaseSlotResponse{Released: true}, nil
		}
		return receipt, s.journal.fenceReceipt(receipt)
	}
	if req.PodUID == "" {
		return receipt, nil
	}
	receipt.Released = true
	if current == nil {
		receipt.PodUID = req.PodUID
		receipt.Tainted = !req.ReuseSlot
	}
	if err := s.journal.recordRelease(s.journal.receipt(req), receipt); err != nil {
		return nil, err
	}
	return receipt, nil
}
