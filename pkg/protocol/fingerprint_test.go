package protocol

import "testing"

func TestIncompleteMemoryFingerprintNeverMatches(t *testing.T) {
	full := CompatibilityFingerprint{Architecture: "amd64", CPUProfileHash: "profile", RunscVersion: "runsc version build"}
	if !full.CompatibleWith(full) {
		t.Fatal("complete matching fingerprints rejected")
	}
	for _, tc := range []struct {
		name   string
		change func(*CompatibilityFingerprint)
	}{
		{"no architecture", func(fp *CompatibilityFingerprint) { fp.Architecture = "" }},
		{"no CPU profile", func(fp *CompatibilityFingerprint) { fp.CPUProfileHash = "" }},
		{"no runtime version", func(fp *CompatibilityFingerprint) { fp.RunscVersion = "" }},
		{"failed runtime probe", func(fp *CompatibilityFingerprint) { fp.RunscVersion = "runsc-unknown" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := full
			tc.change(&other)
			if full.CompatibleWith(other) || other.CompatibleWith(full) || other.CompatibleWith(other) {
				t.Fatal("unknown compatibility admitted memory restore")
			}
		})
	}
}

func TestMemoryFingerprintRequiresEqualArm64PAuthState(t *testing.T) {
	for _, a := range []*bool{nil, new(false), new(true)} {
		for _, b := range []*bool{nil, new(false), new(true)} {
			fp := CompatibilityFingerprint{Architecture: "arm64", CPUProfileHash: "cpu", RunscVersion: "runsc version build", Arm64NoPauth: a}
			node := fp
			node.Arm64NoPauth = b
			want := a != nil && b != nil && *a == *b
			if fp.CompatibleWith(node) != want {
				t.Fatalf("PAuth snapshot=%v target=%v want compatible=%v", a, b, want)
			}
		}
	}
}
