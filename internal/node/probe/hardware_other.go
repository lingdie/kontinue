//go:build !linux || !arm64

package probe

func architectureCapabilities() (string, *bool, error) { return "", nil, nil }
