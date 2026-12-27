package localapp

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const baseArtifact = "HARNESS.base"

type backupBase struct{ root, digest string }

func openBase(archive string) (backupBase, error) {
	if archive == "" {
		return backupBase{}, nil
	}
	dir, err := os.MkdirTemp("", "harness-base-*")
	if err != nil {
		return backupBase{}, err
	}
	_, m, err := restoreArchive(filepath.Join(dir, "base"), archive, backupBase{})
	if err != nil || m.Format != backupFormat || m.Digest == "" || m.BaseDigest != "" {
		os.RemoveAll(dir)
		return backupBase{}, fmt.Errorf("invalid full backup: %w", errors.Join(err, errors.New("a standalone checksummed base is required")))
	}
	return backupBase{dir, m.Digest}, nil
}
func (b backupBase) close() {
	if b.root != "" {
		os.RemoveAll(b.root)
	}
}
func (b backupBase) file(name string) string {
	return filepath.Join(b.root, "base", filepath.FromSlash(name))
}

func (b backupBase) unchanged(name string, in *os.File, size int64) (bool, error) {
	f, err := os.Open(b.file(name))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.Size() != size || !info.Mode().IsRegular() {
		return false, err
	}
	left, right := sha256.New(), sha256.New()
	if _, err := io.CopyN(left, in, size); err != nil {
		return false, err
	}
	if _, err := in.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	if _, err := io.CopyN(right, f, size); err != nil {
		return false, err
	}
	return string(left.Sum(nil)) == string(right.Sum(nil)), nil
}
