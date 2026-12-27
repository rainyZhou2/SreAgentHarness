package localapp

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/store/cpsql"
)

func Merge(ctx context.Context, dataDir, destination string) error {
	if destination == "" || dataDir == "" {
		return errors.New("source and new destination are required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	src, err := filepath.EvalSymlinks(dataDir)
	if err != nil {
		return err
	}
	src, err = filepath.Abs(src)
	if err != nil {
		return err
	}
	out, err := filepath.Abs(destination)
	if err != nil {
		return err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(out))
	if err != nil {
		return err
	}
	out = filepath.Join(parent, filepath.Base(out))
	if rel, err := filepath.Rel(src, out); err == nil && filepath.IsLocal(rel) {
		return errors.New("merge destination must be outside the source")
	}
	release, err := AcquireLock(src)
	if err != nil {
		return err
	}
	defer release()
	unlock, exists, err := lockDirectory(out, false)
	if err != nil {
		return err
	}
	defer unlock()
	if exists {
		return errors.New("merge destination already exists")
	}
	control, _ := controlPath(src)
	for _, path := range []string{kernelPath(src), control} {
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return errors.New("merge requires regular SQLite files")
		}
		release, err := lockFile(path + ".lock")
		if err != nil {
			return err
		}
		defer release()
	}
	stage, err := os.MkdirTemp(parent, ".merge-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	archive := filepath.Join(stage, "source.tar.gz")
	manifest, err := Backup(src, archive)
	if err != nil {
		return err
	}
	if !manifest.HasControlPlane || manifest.EmbeddedControlPlane {
		return errors.New("merge requires separate local databases")
	}
	dst := filepath.Join(stage, "combined")
	if _, _, err = restoreArchive(dst, archive, backupBase{}); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	if err = mergeStaged(ctx, dst); err != nil {
		return fmt.Errorf("merge local databases: %w", err)
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if _, err = os.Lstat(out); !errors.Is(err, os.ErrNotExist) {
		return errors.New("destination no longer available")
	}
	return os.Rename(dst, out)
}

func mergeStaged(ctx context.Context, dir string) error {
	path := filepath.Join(dir, "controlplane.db")
	cp, err := cpsql.OpenSQLite(path)
	if err != nil {
		return err
	}
	if err = cp.Close(); err != nil {
		return err
	}
	kernel, err := localstore.Open(filepath.Join(dir, "harness.db"))
	if err != nil {
		return err
	}
	err = cpsql.ImportSQLite(ctx, kernel.SQLite(), path)
	if err = errors.Join(err, kernel.Close()); err != nil {
		return err
	}
	if up := kernel.Upgraded(); up != nil {
		if err := os.Remove(up.Backup); err != nil {
			return err
		}
	}
	if err = os.Remove(path); err != nil {
		return err
	}
	_, embedded, err := validateSnapshots(dir, false)
	if err != nil {
		return err
	}
	if !embedded {
		return errors.New("merged control plane missing")
	}
	return nil
}
