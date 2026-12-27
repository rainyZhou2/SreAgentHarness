package localapp

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

func AcquireLock(dataDir string) (func(), error) {
	release, _, err := lockDirectory(dataDir, true)
	return release, err
}

// The sibling lock protects the name even while Restore swaps directories.
func lockDirectory(dataDir string, create bool) (func(), bool, error) {
	if dataDir == "" {
		return nil, false, errors.New("local data directory required")
	}
	dir, err := filepath.Abs(dataDir)
	if err != nil {
		return nil, false, err
	}
	if filepath.Dir(dir) == dir {
		return nil, false, errors.New("local storage cannot be a volume root")
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		return nil, false, err
	}
	parent, err := lockFile(filepath.Join(filepath.Dir(dir), "."+filepath.Base(dir)+".lock"))
	if err != nil {
		return nil, false, fmt.Errorf("lock %s: %w", dir, err)
	}
	if create {
		if err := os.MkdirAll(dir, 0700); err != nil {
			parent()
			return nil, false, err
		}
	} else {
		info, err := os.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) {
			return parent, false, nil
		}
		if err != nil {
			parent()
			return nil, false, err
		}
		if !info.IsDir() {
			parent()
			return nil, false, errors.New("restore destination must be a directory, not a link or file")
		}
	}
	inner, err := lockFile(filepath.Join(dir, ".lock"))
	if err != nil {
		parent()
		return nil, false, fmt.Errorf("lock %s: %w", dir, err)
	}
	return sync.OnceFunc(func() { inner(); parent() }), true, nil
}

func lockFile(path string) (func(), error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := lockExclusive(f); err != nil {
		f.Close()
		return nil, fmt.Errorf("another harness may be using this directory: %w", err)
	}
	return func() { _ = f.Close() }, nil
}
