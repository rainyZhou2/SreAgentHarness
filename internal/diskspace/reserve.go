package diskspace

import "errors"

var ErrCapacity = errors.New("insufficient local disk capacity")

func Check(dir string, minimum, additional int64) error {
	if minimum < 0 || additional < 0 {
		return ErrCapacity
	}
	if minimum == 0 {
		return nil
	}
	available, err := freeBytes(dir)
	if err != nil {
		return err
	}
	if available < uint64(minimum)+uint64(additional) {
		return ErrCapacity
	}
	return nil
}
