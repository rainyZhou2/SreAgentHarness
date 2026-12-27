package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	goruntime "runtime"
	"sync"
	"time"

	"github.com/wailsapp/wails/v2/pkg/runtime"
)

// Version is the client version shown in Settings → About (build.sh copies
// it into the app bundle).
var Version = "0.2.0"

// ---------- preferences ----------

// SetPreferences saves the appearance and notification settings.
func (a *App) SetPreferences(p Preferences) error {
	switch p.Theme {
	case "", "light", "dark":
	default:
		return fmt.Errorf("unsupported theme %q", p.Theme)
	}
	if p.PollSeconds != 0 && (p.PollSeconds < 3 || p.PollSeconds > 300) {
		return fmt.Errorf("refresh interval must be 3–300 seconds")
	}
	a.mu.Lock()
	next := a.settings
	next.Preferences = p
	err := a.persistLocked(next)
	a.mu.Unlock()
	if err == nil {
		a.refreshApprovals()
	}
	return err
}

// Disconnect signs out: the client is dropped and a dev-mode connection
// is not restored at the next start. Saved connection fields stay so
// signing in again only needs Connect.
func (a *App) Disconnect() error {
	a.UnwatchRun()
	a.stopLocal()
	a.mu.Lock()
	old := a.settings.OIDC
	a.clearSessionLocked()
	a.settings.Creds.Token = ""
	a.settings.SignedOut = true
	a.settings.OIDC = nil
	a.mu.Unlock()
	if old != nil {
		_ = a.secrets.Delete(oidcKeyService, oidcSecretUser(old.Issuer, old.Subject))
	}
	a.logEvent("info", "signed out")
	a.emit("approvals:update", []any{})
	return a.saveSettings()
}

// ---------- models ----------

// ListModels asks the provider which models a spec's key can use (admin):
// the stored model when spec is nil, otherwise spec with blank secrets
// taken from it.
func (a *App) ListModels(name string, spec map[string]any) (map[string]any, error) {
	c, err := a.c()
	if err != nil {
		return nil, err
	}
	var body any
	if spec != nil {
		body = map[string]any{"spec": spec}
	}
	var out map[string]any
	if err := c.Do(a.ctx, http.MethodPost, "/api/extensions/models/"+url.PathEscape(name)+"/list", body, &out); err != nil {
		a.logEvent("warn", "model discovery failed")
		return nil, err
	}
	return out, nil
}

// ---------- about and diagnostics ----------

type logEntry struct {
	Time  time.Time `json:"time"`
	Level string    `json:"level"`
	Msg   string    `json:"msg"`
}

// eventLog keeps the last client events in memory for diagnostics. It never
// holds request bodies or credentials.
type eventLog struct {
	sync.Mutex
	entries []logEntry
}

const maxLogEntries = 300

func (a *App) logEvent(level, message string) {
	a.events.Lock()
	defer a.events.Unlock()
	a.events.entries = append(a.events.entries, logEntry{Time: time.Now(), Level: level, Msg: message})
	if n := len(a.events.entries); n > maxLogEntries {
		a.events.entries = append([]logEntry(nil), a.events.entries[n-maxLogEntries:]...)
	}
}

// RecentLog returns the newest client events first.
func (a *App) RecentLog(limit int) []logEntry {
	a.events.Lock()
	defer a.events.Unlock()
	if limit <= 0 || limit > len(a.events.entries) {
		limit = len(a.events.entries)
	}
	out := make([]logEntry, 0, limit)
	for i := len(a.events.entries) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, a.events.entries[i])
	}
	return out
}

// About describes the client, the configured server and its health.
func (a *App) About() map[string]any {
	a.mu.Lock()
	s := a.settings
	connected := a.client != nil
	a.mu.Unlock()
	out := map[string]any{
		"version": Version, "os": goruntime.GOOS, "arch": goruntime.GOARCH, "go": goruntime.Version(),
		"settings_path": settingsPath(), "server_url": s.ServerURL, "auth_mode": s.Creds.Mode, "connected": connected,
	}
	out["server"] = a.NetworkDiagnostics()
	return out
}

func (a *App) diagnostics() ([]byte, error) {
	s := a.GetSettings()
	about := a.About()
	delete(about, "settings_path")
	delete(about, "server_url")
	return json.MarshalIndent(map[string]any{
		"exported_at": time.Now().UTC(), "about": about,
		"preferences": s.Preferences, "mode": s.Mode, "events": a.RecentLog(0),
	}, "", "  ")
}

// ExportDiagnostics saves the about information and recent client events
// as JSON (no token, no chat content) and returns the file path.
func (a *App) ExportDiagnostics() (string, error) {
	data, err := a.diagnostics()
	if err != nil {
		return "", err
	}
	name := "sre-harness-diagnostics-" + time.Now().Format("20060102-150405") + ".json"
	home, _ := os.UserHomeDir()
	path := filepath.Join(home, "Downloads", name)
	if a.native {
		path, err = runtime.SaveFileDialog(a.ctx, runtime.SaveDialogOptions{DefaultFilename: name,
			Title: a.tr("Export diagnostics", "导出诊断信息"), DefaultDirectory: filepath.Join(home, "Downloads"),
			Filters: []runtime.FileFilter{{DisplayName: "JSON", Pattern: "*.json"}}})
		if err != nil || path == "" {
			return "", err
		}
	}
	if err := writePrivateFile(path, data); err != nil {
		return "", err
	}
	a.logEvent("info", "diagnostics exported")
	return path, nil
}
