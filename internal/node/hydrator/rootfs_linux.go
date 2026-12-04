package hydrator

import (
	"context"
	"fmt"
	"os"

	"github.com/moby/go-archive/chrootarchive"
)

// The snapshot is an uncompressed OCI changeset. Apply whiteouts and metadata
// in the private bundle before the guest can access its filesystem.
func applyRootfsLayer(ctx context.Context, root, path string) error {
	layer, err := os.Open(path)
	if err != nil {
		return err
	}
	defer layer.Close()
	stop := context.AfterFunc(ctx, func() { _ = layer.Close() })
	defer stop()
	if _, err := chrootarchive.ApplyUncompressedLayer(root, layer, nil); err != nil {
		return fmt.Errorf("apply filesystem checkpoint: %w", err)
	}
	return ctx.Err()
}
