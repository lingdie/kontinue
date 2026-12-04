package storage

import (
	"errors"
	"fmt"
	"io"

	"lukechampine.com/blake3"
)

// ErrBlobIntegrity indicates that a complete storage response disagrees with its manifest.
var ErrBlobIntegrity = errors.New("checkpoint blob integrity mismatch")

// CopyVerifiedBlob streams exactly the declared bytes and checks their BLAKE3
// digest and the end of the object. Discard the output on any error.
func CopyVerifiedBlob(dst io.Writer, src io.Reader, key, expectedHash string, size int64) error {
	if size < 0 || len(expectedHash) != 64 {
		return fmt.Errorf("invalid checkpoint metadata for %s", key)
	}
	hash := blake3.New(32, nil)
	if _, err := io.CopyN(io.MultiWriter(dst, hash), src, size); err != nil {
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("short checkpoint blob %s: %w", key, ErrBlobIntegrity)
		}
		return fmt.Errorf("read checkpoint blob %s: %w", key, err)
	}
	_, end := io.CopyN(io.Discard, src, 1)
	if end != nil && !errors.Is(end, io.EOF) {
		return end
	}
	if end == nil || fmt.Sprintf("%x", hash.Sum(nil)) != expectedHash {
		return fmt.Errorf("%s: %w", key, ErrBlobIntegrity)
	}
	return nil
}
