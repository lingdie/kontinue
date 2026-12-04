package probe

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

func architectureCapabilities() (string, *bool, error) {
	vec, err := unix.Auxv()
	if err != nil {
		return "", nil, fmt.Errorf("read ARM64 hardware capabilities: %w", err)
	}
	return arm64Capabilities(vec)
}

func arm64Capabilities(vec [][2]uintptr) (string, *bool, error) {
	// Linux UAPI linux/auxvec.h and arm64 asm/hwcap.h. Hash all capability
	// words, including features newer than the CPUID library. Unpublished
	// extension words are zero on kernels predating those features.
	var words [4]uintptr
	for _, kv := range vec {
		switch kv[0] {
		case 16: // AT_HWCAP
			words[0] = kv[1]
		case 26: // AT_HWCAP2
			words[1] = kv[1]
		case 29: // AT_HWCAP3
			words[2] = kv[1]
		case 30: // AT_HWCAP4
			words[3] = kv[1]
		}
	}
	if words[0] == 0 {
		return "", nil, errors.New("missing ARM64 AT_HWCAP")
	}
	const paca, pacg = 1 << 30, 1 << 31
	noPauth := words[0]&(paca|pacg) == 0
	return fmt.Sprintf("%x", words), &noPauth, nil
}
