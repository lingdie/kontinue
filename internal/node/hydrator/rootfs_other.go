//go:build !linux

package hydrator

import (
	"context"
	"errors"
)

func applyRootfsLayer(context.Context, string, string) error {
	return errors.New("standalone filesystem restore requires Linux")
}
