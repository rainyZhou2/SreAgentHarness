package localapp

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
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
	if err != nil || m.Format < 2 || m.Digest == "" || m.BaseDigest != "" {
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

func reusable(name string) bool {
	return strings.HasPrefix(name, "events/") || strings.HasPrefix(name, "artifacts/")
}

func deltaTarget(name string) bool {
	return name == "harness.db" || name == "controlplane.db" || reusable(name)
}

const (
	deltaSize        = "HARNESS.delta"
	deltaBlock int64 = 32 << 10
)

// Format 3 stores a little-endian change bitmap followed by the changed
// blocks in order. The logical length also defines the last block size.
type blockMap []byte

func newBlockMap(size int64) blockMap {
	return make(blockMap, (size+8*deltaBlock-1)/(8*deltaBlock))
}

func (m blockMap) changed(index int64) bool { return m[index/8]&(1<<(index%8)) != 0 }

func (b backupBase) changes(name string, in *os.File, size int64) (blockMap, int64, error) {
	old, err := os.Open(b.file(name))
	if errors.Is(err, os.ErrNotExist) {
		return nil, size, nil
	}
	if err != nil {
		return nil, 0, err
	}
	defer old.Close()
	bits := newBlockMap(size)
	encoded := int64(len(bits))
	left, right := make([]byte, min(size, deltaBlock)), make([]byte, min(size, deltaBlock))
	for pos := int64(0); pos < size; pos += deltaBlock {
		n := min(deltaBlock, size-pos)
		if _, err := in.ReadAt(left[:n], pos); err != nil {
			return nil, 0, err
		}
		_, err := old.ReadAt(right[:n], pos)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, 0, err
		}
		if err != nil || !bytes.Equal(left[:n], right[:n]) {
			i := pos / deltaBlock
			bits[i/8] |= 1 << (i % 8)
			encoded += n
		}
	}
	if reusable(name) && encoded == int64(len(bits)) {
		info, err := old.Stat()
		if err != nil {
			return nil, 0, err
		}
		if info.Size() == size {
			return nil, 0, nil
		}
	}
	if encoded >= size {
		return nil, size, nil
	}
	return bits, encoded, nil
}

func (m blockMap) write(w io.Writer, hash io.Writer, in io.Reader, size int64) error {
	if _, err := w.Write(m); err != nil {
		return err
	}
	both := io.MultiWriter(w, hash)
	buf := make([]byte, deltaBlock)
	for pos := int64(0); pos < size; pos += deltaBlock {
		chunk := buf[:min(deltaBlock, size-pos)]
		if _, err := io.ReadFull(in, chunk); err != nil {
			return err
		}
		dest := hash
		if m.changed(pos / deltaBlock) {
			dest = both
		}
		if _, err := dest.Write(chunk); err != nil {
			return err
		}
	}
	return nil
}

func (b backupBase) apply(name string, dst io.Writer, patch io.Reader, size, encoded int64) error {
	old, err := os.Open(b.file(name))
	if err != nil {
		return err
	}
	defer old.Close()
	bits := newBlockMap(size)
	if _, err := io.ReadFull(patch, bits); err != nil {
		return err
	}
	remaining := encoded - int64(len(bits))
	buf := make([]byte, deltaBlock)
	for pos := int64(0); pos < size; pos += deltaBlock {
		chunk := buf[:min(deltaBlock, size-pos)]
		if bits.changed(pos / deltaBlock) {
			if _, err := io.ReadFull(patch, chunk); err != nil {
				return err
			}
			remaining -= int64(len(chunk))
		} else if _, err := old.ReadAt(chunk, pos); err != nil {
			return err
		}
		if _, err := dst.Write(chunk); err != nil {
			return err
		}
	}
	for i := (size + deltaBlock - 1) / deltaBlock; i < int64(len(bits))*8; i++ {
		if bits.changed(i) {
			return errors.New("out of range delta block")
		}
	}
	if remaining != 0 {
		return errors.New("incorrect delta length")
	}
	return nil
}
