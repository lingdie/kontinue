package protocol

import (
	"fmt"
	"strings"
	"testing"
)

func TestRetentionReviewBounds(t *testing.T) {
	hash := strings.Repeat("a", 64)
	record := ReleaseCandidate{ReceiptKey: hash, PodHash: hash}
	r := RetentionReview{ID: hash}
	if !r.Valid() {
		t.Fatal("empty approval rejected")
	}
	for i := range SnapshotReviewLimit {
		r.Snapshots = append(r.Snapshots, fmt.Sprint(i))
	}
	for i := range ReleaseReviewLimit {
		r.Releases = append(r.Releases, ReleaseCandidate{PodHash: fmt.Sprintf("%064x", i)})
	}
	if !r.Valid() {
		t.Fatal("full proposal rejected")
	}
	for i, bad := range []*RetentionReview{nil, {}, {ID: hash, Snapshots: []string{"x", "x"}}, {ID: hash, Snapshots: []string{"../x"}}, {ID: hash, Releases: []ReleaseCandidate{{ReceiptKey: "../x", PodHash: hash}}}, {ID: hash, Releases: []ReleaseCandidate{{}}}, {ID: hash, Releases: []ReleaseCandidate{record, record}}, {ID: hash, Snapshots: append(r.Snapshots, "x")}, {ID: hash, Releases: append(r.Releases, record)}} {
		if bad.Valid() {
			t.Fatalf("invalid proposal %d accepted", i)
		}
	}
}
