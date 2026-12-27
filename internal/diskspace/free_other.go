//go:build !linux && !darwin && !freebsd && !dragonfly && !windows

package diskspace

import "errors"

func freeBytes(string) (uint64, error) {
	return 0, errors.New("free space measurement unavailable on this platform")
}
