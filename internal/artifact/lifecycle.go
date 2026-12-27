package artifact

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

func syncDirectory(root *os.Root, dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := root.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func replayKind(kind string) bool {
	switch kind {
	case "model-request", "model-response", "prompt-manifest":
		return true
	}
	return false
}

type PruneReport struct {
	Files  int   `json:"files"`
	Bytes  int64 `json:"bytes"`
	DryRun bool  `json:"dry_run"`
}

func (s *FS) PruneReplay(ctx context.Context, cutoff time.Time, dryRun bool, limit int) (PruneReport, error) {
	report := PruneReport{DryRun: dryRun}
	if cutoff.IsZero() || !cutoff.Before(time.Now()) || limit < 0 {
		return report, errors.New("invalid replay retention")
	}
	s.quotaMu.Lock()
	defer s.quotaMu.Unlock()
	root, err := s.openRoot()
	if errors.Is(err, os.ErrNotExist) {
		return report, nil
	}
	if err != nil {
		return report, err
	}
	defer root.Close()
	var walk func(string, int) error
	walk = func(dir string, depth int) error {
		f, err := root.Open(dir)
		if err != nil {
			return err
		}
		defer f.Close()
		for {
			entries, err := f.ReadDir(128)
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			for _, entry := range entries {
				if err := ctx.Err(); err != nil {
					return err
				}
				if limit > 0 && report.Files >= limit {
					return nil
				}
				name := filepath.Join(dir, entry.Name())
				if depth < 2 {
					if entry.IsDir() && (depth == 0 || replayKind(entry.Name())) {
						if err := walk(name, depth+1); err != nil {
							return err
						}
					}
					continue
				}
				if !entry.Type().IsRegular() {
					continue
				}
				st, err := root.Lstat(name)
				if err != nil {
					return err
				}
				if !st.Mode().IsRegular() || !st.ModTime().Before(cutoff) {
					continue
				}
				if !dryRun {
					if err = root.Remove(name); err != nil {
						return err
					}
					s.measured = false
				}
				report.Files++
				report.Bytes += st.Size()
			}
		}
	}
	err = walk(".", 0)
	return report, err
}
