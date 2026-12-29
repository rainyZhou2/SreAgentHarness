package main

import (
	"fmt"
	"go-sre-harness/internal/artifact"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

func TestInspectionBridge(t *testing.T) {
	const body = `{"schema_version":3,"through_step":0,"through_status":"SUCCEEDED","calls":[]}`
	raw := body
	app := bridgeTestApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != "/api/runs/r/inspection" || q.Get("work_id") != "w" || q.Get("generation") != "2" || q.Get("stage_id") != "check" {
			t.Errorf("unexpected request %s", r.URL)
		}
		if !q.Has("through_step") {
			fmt.Fprint(w, `{"run_id":"r"}`)
			return
		}
		if q.Get("through_step") != "0" || q.Get("version") != "4" {
			t.Error("missing committed identity")
		}
		fmt.Fprint(w, raw)
	}))
	if view, err := app.InspectRun("r", "w", 2, "check"); err != nil || view["run_id"] != "r" {
		t.Fatal(view, err)
	}
	if _, err := app.InspectRun("../runs", "w", 2, "check"); err == nil {
		t.Fatal("path accepted")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "fork.json")
	save := func() (string, error) {
		return app.exportFork("r", "w", 2, "check", 4, 0, func() (string, error) { return path, nil })
	}
	for _, bad := range []string{`{"schema_version":3,"through_step":0,"calls":[],"private":"text"}`, `{"schema_version":3,"through_step":2,"through_status":"SUCCEEDED","calls":[]}`} {
		raw = bad
		if _, err := save(); err == nil {
			t.Fatal("unexpected export")
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatal("invalid response saved")
		}
	}
	raw = body
	digest, err := save()
	if err != nil || digest != artifact.Hash([]byte(raw)) {
		t.Fatal(digest, err)
	}
	saved, err := os.ReadFile(path)
	if err != nil || string(saved) != raw {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal(err)
	}
	if _, err := save(); err == nil {
		t.Fatal("existing file overwritten")
	}
}
