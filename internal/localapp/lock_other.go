//go:build !unix && !windows

package localapp

import (
	"errors"
	"os"
)

func lockExclusive(*os.File) error {
	return errors.New("exclusive local storage locks are unsupported on this platform")
}
