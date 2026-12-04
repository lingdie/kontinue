package probe

import "testing"

func TestArm64Capabilities(t *testing.T) {
	if _, _, err := arm64Capabilities([][2]uintptr{{26, 7}}); err == nil {
		t.Fatal("missing primary capabilities treated as PAuth disabled")
	}
	seen := map[string]bool{}
	for _, word := range []uintptr{1, 1 << 30, 1 << 31, 1<<30 | 1<<31} {
		for _, extension := range []uintptr{0, 1, 1 << 55} {
			profile, disabled, err := arm64Capabilities([][2]uintptr{{16, word}, {26, extension}})
			if err != nil || disabled == nil || *disabled != (word == 1) || seen[profile] {
				t.Fatalf("capabilities %#x %#x: %q disabled=%v err=%v", word, extension, profile, disabled, err)
			}
			seen[profile] = true
		}
	}
}
