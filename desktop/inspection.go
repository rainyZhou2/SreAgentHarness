package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"time"

	"github.com/wailsapp/wails/v2/pkg/runtime"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/workbench/forkinput"
)

var inspectionID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

func inspectionPath(run, work string, generation int, stage string) (string, error) {
	if !inspectionID.MatchString(run) || work == "" || len(work) > 128 || generation < 1 || stage == "" || len(stage) > 256 {
		return "", errors.New("invalid inspection scope")
	}
	q := url.Values{"work_id": {work}, "generation": {strconv.Itoa(generation)}, "stage_id": {stage}}
	return "/api/runs/" + run + "/inspection?" + q.Encode(), nil
}

func (a *App) InspectRun(run, work string, generation int, stage string) (map[string]any, error) {
	path, err := inspectionPath(run, work, generation, stage)
	if err != nil {
		return nil, err
	}
	return a.get(path)
}

func (a *App) ExportFork(run, work string, generation int, stage string, version, step int64) (string, error) {
	if !a.native {
		return "", errors.New("native file selector unavailable")
	}
	return a.exportFork(run, work, generation, stage, version, step, func() (string, error) {
		return runtime.SaveFileDialog(a.ctx, runtime.SaveDialogOptions{
			Title:           a.tr("Export redacted fork", "导出脱敏分叉"),
			DefaultFilename: fmt.Sprintf("fork-step-%d.json", step),
			Filters:         []runtime.FileFilter{{DisplayName: "JSON", Pattern: "*.json"}},
		})
	})
}

func (a *App) exportFork(run, work string, generation int, stage string, version, step int64, choose func() (string, error)) (string, error) {
	base, err := inspectionPath(run, work, generation, stage)
	if err != nil || version < 1 || step < 0 {
		return "", errors.New("invalid export scope")
	}
	c, err := a.c()
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(a.ctx, 15*time.Second)
	raw, _, _, err := c.Download(ctx, fmt.Sprintf("%s&version=%d&through_step=%d", base, version, step), 2<<20)
	cancel()
	if err != nil {
		return "", err
	}
	recording, err := forkinput.Decode(raw)
	if err != nil || recording.ThroughStep != step {
		return "", errors.New("invalid redacted fork")
	}
	path, err := choose()
	if err != nil || path == "" {
		return "", err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if err != nil {
		return "", err
	}
	_, writeErr := f.Write(raw)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return "", errors.Join(err, os.Remove(path))
	}
	return artifact.Hash(raw), nil
}
