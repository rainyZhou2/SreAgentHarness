package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go-sre-harness/desktop/harness"
)

func bridgeTestApp(t *testing.T, handler http.Handler) *App {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	c, err := harness.New(srv.URL, harness.Credentials{Mode: "bearer", Token: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	return &App{ctx: context.Background(), client: c, settings: Settings{ServerURL: srv.URL}}
}

func TestWebToolBridge(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /api/extensions/web-tools/search", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Version int64 `json:"expected_version"`
			Enabled bool  `json:"enabled"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Version != 3 || !body.Enabled {
			t.Errorf("invalid request %v %v", body, err)
		}
		w.Write([]byte(`{"version":4}`))
	})
	mux.HandleFunc("DELETE /api/extensions/web-tools/search", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	app := bridgeTestApp(t, mux)
	got, err := app.PutExtension("web-tools", "search", map[string]any{"provider": "brave"}, true, 3)
	if err != nil || got["version"] != float64(4) {
		t.Fatalf("unexpected result %v %v", got, err)
	}
	if err = app.DeleteExtension("web-tools", "search"); err != nil {
		t.Fatal(err)
	}
	if _, err = app.PutExtension("../admin", "search", nil, false, 0); err == nil {
		t.Fatal("accepted unknown extension")
	}
}

func TestSessionSearchCursor(t *testing.T) {
	app := bridgeTestApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != "/api/sessions" || q.Get("cursor") != "a+/=&" || q.Get("status") != "archived" || q.Get("q") != "hello" || q.Get("limit") != "100" {
			t.Error(r.URL)
		}
		w.Write([]byte(`{"sessions":[],"next_cursor":"page3"}`))
	}))
	page, err := app.SearchSessions("archived", " hello ", 100, "a+/=&")
	if err != nil || page["next_cursor"] != "page3" {
		t.Fatal(page, err)
	}
}

func TestDiagnosticsOmitSensitiveSettings(t *testing.T) {
	app := bridgeTestApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" || r.Header.Get("Authorization") != "" {
			t.Error("diagnostics requested private data")
		}
	}))
	app.settings.Creds.Token = "private-secret"
	app.settings.LocalDataDir = "private-location"
	app.settings.ModelBaseURL = "https://example.test/private-model"
	app.logEvent("info", "verification complete")
	data, err := app.diagnostics()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "private-") || strings.Contains(string(data), app.settings.ServerURL) || !strings.Contains(string(data), "verification complete") {
		t.Fatal("diagnostics fields not restricted")
	}
	if len(NewApp().RecentLog(1)) != 0 {
		t.Fatal("event leaked across clients")
	}
}

func TestPreferencesCommitBeforePublication(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("XDG_CONFIG_HOME", dir)
	t.Setenv("AppData", dir)
	app := NewApp()
	app.settings.Creds.Token = "session-token"
	if err := app.SetPreferences(Preferences{PollSeconds: 1}); err == nil {
		t.Fatal("invalid refresh interval accepted")
	}
	saved := Preferences{Theme: "dark", NoGlass: true, PollSeconds: 15}
	if err := app.SetPreferences(saved); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(settingsPath())
	if err != nil || strings.Contains(string(data), "session-token") || !strings.Contains(string(data), "dark") {
		t.Fatal("unexpected preference persistence", err)
	}
	if err := os.Rename(settingsPath(), settingsPath()+".test"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(settingsPath(), 0700); err != nil {
		t.Fatal(err)
	}
	if err := app.SetPreferences(Preferences{Theme: "light"}); err == nil {
		t.Fatal("reported success after failed write")
	}
	if app.GetSettings().Preferences != saved {
		t.Fatal("published failed preferences")
	}
}

func TestUnwatchCancelsInFlightIdentityLookup(t *testing.T) {
	started := make(chan struct{})
	app := bridgeTestApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	}))
	done := make(chan error, 1)
	go func() { done <- app.WatchRun("run", 0) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("identity request missing")
	}
	app.UnwatchRun()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected watch error %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stale subscription")
	}
}

func TestDecisionsRequireVersionAndHash(t *testing.T) {
	app := bridgeTestApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/api/runs/run" {
			t.Error("unexpected request", r.Method, r.URL)
		}
		w.Write([]byte(`{"run":{}}`))
	}))
	if _, err := app.WorkCommand("work", "pause", nil, 0, ""); err == nil {
		t.Error("missing Work version")
	}
	if _, err := app.DecideAction("act", true, "", ""); err == nil {
		t.Error("missing intent hash")
	}
	if _, err := app.ApproveFromInbox("bad", "approval", "", true, ""); err == nil {
		t.Error("missing action hash")
	}
	if _, err := app.ApproveFromInbox("run", "approval", "pinned", true, ""); err == nil {
		t.Error("missing Run version")
	}
}

func TestWorkViewUsesInlineCardsAndLimitsFallbackToPendingActions(t *testing.T) {
	for _, inline := range []bool{true, false} {
		t.Run(fmt.Sprint(inline), func(t *testing.T) {
			var reads atomic.Int32
			app := bridgeTestApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/works/w":
					fmt.Fprint(w, `{"id":"w"}`)
				case "/api/works/w/actions":
					if r.URL.Query().Get("include") != "approval_cards" {
						t.Error("missing expansion")
					}
					body := map[string]any{"items": []any{map[string]string{"id": "a", "state": "WAITING_APPROVAL"}, map[string]string{"id": "b", "state": "VERIFIED"}}}
					if inline {
						body["approval_cards"] = map[string]any{"a": map[string]string{"action_id": "a"}}
					}
					_ = json.NewEncoder(w).Encode(body)
				case "/api/actions/a/approval-card":
					reads.Add(1)
					fmt.Fprint(w, `{"action_id":"a"}`)
				case "/api/actions/b/approval-card":
					t.Error("fetched an inactive action")
				default:
					fmt.Fprint(w, `{"items":[]}`)
				}
			}))
			view, err := app.WorkView("w")
			cards, _ := view["approval_cards"].(map[string]any)
			if err != nil || cards["a"] == nil || inline && reads.Load() != 0 || !inline && reads.Load() != 1 {
				t.Fatalf("incorrect approval card reads: %d %v", reads.Load(), err)
			}
		})
	}
}

func TestRunViewDistinguishesAbsentFlowAndUnavailableHistory(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusServiceUnavailable} {
		app := bridgeTestApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/flow") {
				http.Error(w, "no flow", status)
				return
			}
			fmt.Fprint(w, "{}")
		}))
		view, err := app.RunView("r")
		if err != nil || (view["partial"] == true) != (status == http.StatusServiceUnavailable) {
			t.Fatalf("flow status %d: %v %v", status, view, err)
		}
	}
}
