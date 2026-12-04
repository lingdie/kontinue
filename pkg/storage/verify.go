package storage

import (
	"errors"
	"fmt"
	"io"

	"lukechampine.com/blake3"
)

// CopyVerifiedBlob streams exactly the declared bytes and checks their BLAKE3
// digest and the end of the object. Discard the output on any error.
func CopyVerifiedBlob(dst io.Writer, src io.Reader, key, expectedHash string, size int64) error {
	if size < 0 || len(expectedHash) != 64 {
		return fmt.Errorf("invalid checkpoint metadata for %s", key)
	}
	hash := blake3.New(32, nil)
	if _, err := io.CopyN(io.MultiWriter(dst, hash), src, size); err != nil {
		return fmt.Errorf("read checkpoint blob %s: %w", key, err)
	}
	_, end := io.CopyN(io.Discard, src, 1)
	if end == nil || fmt.Sprintf("%x", hash.Sum(nil)) != expectedHash {
		return fmt.Errorf("checkpoint blob %s does not match the staged manifest", key)
	}
	if !errors.Is(end, io.EOF) {
		return end
	}
	return nil
}
