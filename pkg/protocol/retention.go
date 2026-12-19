package protocol

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

const (
	SnapshotReviewLimit = 16
	ReleaseReviewLimit  = 128
)

// ReleaseKey is also the durable receipt basename. Keep its encoding stable
// across worker restarts and control-plane upgrades.
func (r ReleaseSlotRequest) ReleaseKey() string {
	key, _ := json.Marshal([]any{r.SlotID, r.SandboxID, r.ExecutionID, r.LifecycleID})
	digest := sha256.Sum256(key)
	return hex.EncodeToString(digest[:])
}

func PodUIDHash(uid string) string {
	digest := sha256.Sum256([]byte(uid))
	return hex.EncodeToString(digest[:])
}

// An empty receipt key denotes the Pod's retirement fence. No credentials,
// file paths or raw ownership records are sent through the runtime catalog.
type ReleaseCandidate struct {
	ReceiptKey string `json:"receiptKey,omitempty"`
	PodHash    string `json:"podHash"`
}

type RetentionReview struct {
	ID        string             `json:"id"`
	Snapshots []string           `json:"snapshots,omitempty"`
	Releases  []ReleaseCandidate `json:"releases,omitempty"`
}

type RetentionReviewResponse struct {
	Accepted bool `json:"accepted"`
}

func (r *RetentionReview) Valid() bool {
	if r == nil || !ValidChunkHash(r.ID) || len(r.Snapshots) > SnapshotReviewLimit || len(r.Releases) > ReleaseReviewLimit {
		return false
	}
	ids := make(map[string]bool)
	for _, id := range r.Snapshots {
		if !ValidSnapshotID(id) || ids[id] {
			return false
		}
		ids[id] = true
	}
	seen := make(map[string]bool)
	for _, record := range r.Releases {
		if !ValidChunkHash(record.PodHash) {
			return false
		}
		key := record.ReceiptKey
		if key == "" {
			key = "pod/" + record.PodHash
		} else if !ValidChunkHash(key) {
			return false
		}
		if seen[key] {
			return false
		}
		seen[key] = true
	}
	return true
}
