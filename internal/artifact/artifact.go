// Package artifact stores large or sensitive payloads (inputs, decisions, tool
// outputs) outside the database. The database only keeps refs and hashes
// (§5.1). Objects are content-addressed, so re-uploading after a crash is
// idempotent and an orphan left by a failed DB commit is harmless (GC later).
package artifact

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go-sre-harness/internal/diskspace"
)

var ErrNotFound = errors.New("artifact not found")

type Store interface {
	// Put durably stores data and returns an immutable ref plus its sha256 hash.
	Put(ctx context.Context, tenantID, kind string, data []byte) (ref, hash string, err error)
	// Get returns the bytes for a ref, refusing refs of another tenant.
	Get(ctx context.Context, tenantID, ref string) ([]byte, error)
}

func Hash(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func objectKey(tenantID, kind string, data []byte) (string, string, error) {
	if tenantID == "" || strings.ContainsAny(tenantID, "/\\.") || kind == "" || strings.ContainsAny(kind, "/\\.") {
		return "", "", fmt.Errorf("artifact: invalid tenant or kind")
	}
	h := Hash(data)
	return tenantID + "/" + kind + "/" + strings.TrimPrefix(h, "sha256:"), h, nil
}

func parseRef(scheme, tenantID, ref string) (string, error) {
	key, ok := strings.CutPrefix(ref, scheme+"://")
	if !ok || !strings.HasPrefix(key, tenantID+"/") || strings.Contains(key, "..") {
		return "", ErrNotFound
	}
	return key, nil
}

// FS is a filesystem-backed store suitable for single-node deployments and
// development; production uses S3/MinIO behind the same interface.
type FS struct {
	Root         string
	MaxBytes     int64
	MinFreeBytes int64
	quotaMu      sync.Mutex
	measured     bool
	used         int64
}

var ErrCapacity = errors.New("artifact capacity exhausted")

func (s *FS) account(ctx context.Context) error {
	if s.measured {
		return nil
	}
	var used int64
	err := filepath.WalkDir(s.Root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			if path == s.Root && errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.Type().IsRegular() {
			st, err := d.Info()
			if err != nil {
				return err
			}
			used += st.Size()
		}
		return nil
	})
	if err != nil {
		return err
	}
	s.used = used
	s.measured = true
	return nil
}

func (s *FS) openRoot() (*os.Root, error) {
	st, err := os.Lstat(s.Root)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() {
		return nil, errors.New("invalid artifact directory")
	}
	return os.OpenRoot(s.Root)
}

func artifactParent(root *os.Root, name string, create bool) error {
	dir := filepath.Dir(name)
	for _, path := range []string{filepath.Dir(dir), dir} {
		if create {
			if err := root.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
				return err
			}
		}
		st, err := root.Lstat(path)
		if err != nil {
			return err
		}
		if !st.IsDir() {
			return errors.New("invalid artifact parent")
		}
	}
	return nil
}

func (s *FS) Put(ctx context.Context, tenantID, kind string, data []byte) (string, string, error) {
	key, h, err := objectKey(tenantID, kind, data)
	if err != nil {
		return "", "", err
	}
	if err = ctx.Err(); err != nil {
		return "", "", err
	}
	if len(data) > MaxObjectBytes {
		return "", "", ErrCapacity
	}
	s.quotaMu.Lock()
	defer s.quotaMu.Unlock()
	if err = os.MkdirAll(s.Root, 0700); err != nil {
		return "", "", err
	}
	root, err := s.openRoot()
	if err != nil {
		return "", "", err
	}
	defer root.Close()
	name := filepath.FromSlash(key)
	dir := filepath.Dir(name)
	if err = artifactParent(root, name, true); err != nil {
		return "", "", err
	}
	if st, e := root.Lstat(name); e == nil {
		if !st.Mode().IsRegular() || st.Size() != int64(len(data)) {
			return "", "", ErrCorrupt
		}
		if _, err = readVerified(root, name); err != nil {
			return "", "", err
		}
		if replayKind(kind) {
			now := time.Now()
			if err = root.Chtimes(name, now, now); err != nil {
				return "", "", err
			}
		}
		return "fs://" + key, h, nil
	} else if !errors.Is(e, os.ErrNotExist) {
		return "", "", e
	}
	if s.MaxBytes > 0 {
		if err = s.account(ctx); err != nil {
			return "", "", err
		}
		if int64(len(data)) > s.MaxBytes-s.used {
			return "", "", ErrCapacity
		}
	}
	if err = diskspace.Check(s.Root, s.MinFreeBytes, int64(len(data))); err != nil {
		return "", "", errors.Join(ErrCapacity, err)
	}
	if err = ctx.Err(); err != nil {
		return "", "", err
	}
	tmp := filepath.Join(dir, ".tmp-"+rand.Text())
	file, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", "", err
	}
	defer root.Remove(tmp)
	if _, err = file.Write(data); err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close(), ctx.Err()); err != nil {
		return "", "", err
	}
	if err = root.Rename(tmp, name); err != nil {
		return "", "", err
	}
	if s.MaxBytes > 0 {
		s.used += int64(len(data))
	}
	if err = syncDirectory(root, dir); err != nil {
		return "", "", err
	}
	return "fs://" + key, h, nil
}

func fileKey(tenantID, ref string) (string, error) {
	key, err := parseRef("fs", tenantID, ref)
	parts := strings.Split(key, "/")
	if err != nil || len(parts) != 3 || parts[0] == "" || parts[1] == "" || strings.ContainsAny(key, "\\.") || len(parts[2]) != sha256.Size*2 {
		return "", ErrNotFound
	}
	if _, err = hex.DecodeString(parts[2]); err != nil {
		return "", ErrNotFound
	}
	return filepath.FromSlash(key), nil
}

func readVerified(root *os.Root, name string) ([]byte, error) {
	st, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() > MaxObjectBytes {
		return nil, ErrCorrupt
	}
	file, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, MaxObjectBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > MaxObjectBytes || Hash(data) != "sha256:"+filepath.Base(name) {
		return nil, ErrCorrupt
	}
	return data, nil
}

func (s *FS) Get(ctx context.Context, tenantID, ref string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key, err := fileKey(tenantID, ref)
	if err != nil {
		return nil, err
	}
	root, err := s.openRoot()
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if err = artifactParent(root, key, false); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	data, err := readVerified(root, key)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	return data, err
}

// Memory is an in-process store for tests. FailPuts makes Put fail, to verify
// that a step is never reported successful without its artifact (§22.1).
type Memory struct {
	mu       sync.Mutex
	objects  map[string][]byte
	FailPuts bool
}

func NewMemory() *Memory { return &Memory{objects: map[string][]byte{}} }

func (m *Memory) Put(_ context.Context, tenantID, kind string, data []byte) (string, string, error) {
	key, h, err := objectKey(tenantID, kind, data)
	if err != nil {
		return "", "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.FailPuts {
		return "", "", errors.New("artifact store unavailable")
	}
	m.objects[key] = append([]byte(nil), data...)
	return "mem://" + key, h, nil
}

func (m *Memory) SetFailPuts(v bool) {
	m.mu.Lock()
	m.FailPuts = v
	m.mu.Unlock()
}

func (m *Memory) Get(_ context.Context, tenantID, ref string) ([]byte, error) {
	key, err := parseRef("mem", tenantID, ref)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.objects[key]
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), data...), nil
}

// Deleter is implemented by stores that support retention deletes.
type Deleter interface {
	Delete(ctx context.Context, tenantID, ref string) error
}

func (s *FS) Delete(ctx context.Context, tenantID, ref string) error {
	key, err := fileKey(tenantID, ref)
	if err != nil {
		return err
	}
	s.quotaMu.Lock()
	defer s.quotaMu.Unlock()
	if err = ctx.Err(); err != nil {
		return err
	}
	root, err := s.openRoot()
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	if err = artifactParent(root, key, false); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	err = root.Remove(key)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err == nil {
		s.measured = false
	}
	return err
}

func (m *Memory) Delete(_ context.Context, tenantID, ref string) error {
	key, err := parseRef("mem", tenantID, ref)
	if err != nil {
		return err
	}
	m.mu.Lock()
	delete(m.objects, key)
	m.mu.Unlock()
	return nil
}
