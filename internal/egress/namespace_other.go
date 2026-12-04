//go:build !linux

package egress

import (
	"context"
	"errors"
	"os"
)

func Install(context.Context, string, string, string, bool) (*os.File, error) {
	return nil, errors.New("Carrier egress filtering requires Linux")
}

func PinnedPath(*os.File) string { return "" }

func CheckRuntime(context.Context) error {
	return errors.New("Carrier egress filtering requires Linux")
}
