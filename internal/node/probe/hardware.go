package probe

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strings"

	"github.com/klauspost/cpuid/v2"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// DetectNodeFingerprint binds the version reported by the runtime to the CPU
// feature set and page size of the worker that will checkpoint or restore.
func DetectNodeFingerprint(runscVersion string) (protocol.CompatibilityFingerprint, error) {
	features := cpuid.CPU.FeatureSet()
	if len(features) == 0 {
		return protocol.CompatibilityFingerprint{}, errors.New("worker CPU features unavailable")
	}
	slices.Sort(features)
	platform, noPauth, err := architectureCapabilities()
	if err != nil {
		return protocol.CompatibilityFingerprint{}, err
	}
	profile := fmt.Sprintf("%s:%d:%s:%s", runtime.GOARCH, os.Getpagesize(), strings.Join(features, ","), platform)
	sum := sha256.Sum256([]byte(profile))
	return protocol.CompatibilityFingerprint{
		Architecture: runtime.GOARCH, CPUProfileHash: hex.EncodeToString(sum[:]),
		CPUFeatures: features, RunscVersion: runscVersion, Arm64NoPauth: noPauth,
	}, nil
}
