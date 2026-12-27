package localapp

import (
	"context"
	"errors"
	"os"

	"time"

	"go-sre-harness/internal/localdb"
	"go-sre-harness/internal/localstore"
)

func Archive(ctx context.Context, dir string, age time.Duration, limit int, dryRun bool) (localstore.ArchiveReport, error) {
	var report localstore.ArchiveReport
	if age <= 0 {
		return report, errors.New("older-than must be positive")
	}
	release, exists, err := lockDirectory(dir, false)
	if err != nil {
		return report, err
	}
	defer release()
	if !exists {
		return report, os.ErrNotExist
	}
	path := kernelPath(dir)
	info, err := os.Lstat(path)
	if err != nil {
		return report, err
	}
	if !info.Mode().IsRegular() {
		return report, errors.New("invalid local database file")
	}
	unlock, err := lockFile(path + ".lock")
	if err != nil {
		return report, err
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	version, err := localstore.InspectSQLite(ctx, path)
	if err != nil {
		return report, err
	}
	if version != localstore.SchemaVersion {
		return report, errors.New("open the database with the matching harness version before archiving")
	}
	cfg, err := runtimeFile(dir, "")
	if err != nil {
		return report, err
	}
	db, err := localdb.Open(path, cfg.limits())
	if err != nil {
		return report, err
	}
	report, err = localstore.ArchiveEvents(ctx, db, time.Now().Add(-age), limit, dryRun)
	return report, errors.Join(err, db.Close())
}
