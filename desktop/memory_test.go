package main

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestLearnedMemoriesPage(t *testing.T) {
	app := bridgeTestApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != http.MethodGet || r.URL.Path != "/api/memories" || q.Get("q") != "a & 稳定" ||
			q.Get("cursor") != "v1.+/" || q.Get("status") != "APPROVED" || q.Get("limit") != "200" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		_, _ = w.Write([]byte(`{"memories":[{"id":"private","scope":"user"},{"id":"service","scope":"service"}],"next_cursor":"next"}`))
	}))
	page, err := app.LearnedMemoriesPage("APPROVED", "a & 稳定", "v1.+/")
	if err != nil || page.NextCursor != "next" || len(page.Memories) != 1 || page.Memories[0]["id"] != "service" {
		t.Fatalf("unexpected page %+v, %v", page, err)
	}
	for _, args := range [][3]string{{"ACTIVE", "", ""}, {"VERIFIED", strings.Repeat("x", 1025), ""}, {"STALE", "", strings.Repeat("x", 2049)}} {
		if _, err = app.LearnedMemoriesPage(args[0], args[1], args[2]); err == nil {
			t.Errorf("accepted invalid list arguments")
		}
	}
}

func TestMemoryGovernance(t *testing.T) {
	for _, tc := range []struct {
		name, route, body string
		call              func(*App) error
	}{
		{"approve", "POST /api/memories/m/approve", `{"expected_version":7}`, func(a *App) error {
			return a.ApproveMemory("m", 7)
		}},
		{"reject", "POST /api/memories/m/transition", `{"expected_status":"VERIFIED","to":"REVOKED","reason":"incorrect"}`, func(a *App) error {
			return a.ReviewMemory("m", "VERIFIED", "reject", "incorrect")
		}},
		{"archive", "POST /api/memories/m/transition", `{"expected_status":"APPROVED","to":"REVOKED","reason":""}`, func(a *App) error {
			return a.ReviewMemory("m", "APPROVED", "archive", "")
		}},
		{"revise", "PATCH /api/memories/m", `{"expected_version":4,"title":"new","content":"fix","reason":"review"}`, func(a *App) error {
			_, err := a.ReviseMemory("m", 4, "new", "fix", "review", nil)
			return err
		}},
		{"resubmit", "PATCH /api/memories/m", `{"expected_version":5,"title":"new","content":"fix","reason":"review","evidence_refs":["run:1","run:2"]}`, func(a *App) error {
			_, err := a.ReviseMemory("m", 5, "new", "fix", "review", []string{"run:1", "run:2"})
			return err
		}},
		{"clean-up", "POST /api/memory/curation/p/decide", `{"decision":"apply","reason":"duplicate"}`, func(a *App) error {
			return a.DecideCuration("p", "apply", "duplicate")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := bridgeTestApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var got, want map[string]any
				if err := json.Unmarshal([]byte(tc.body), &want); err != nil {
					t.Error(err)
				}
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(got, want) ||
					r.Method+" "+r.URL.Path != tc.route || r.Header.Get("Idempotency-Key") == "" {
					t.Errorf("bad request %s %s %+v (%v)", r.Method, r.URL, got, err)
				}
				_, _ = w.Write([]byte(`{"memory":{"status":"CANDIDATE"}}`))
			}))
			if err := tc.call(app); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestMemoryInvalidDecisionsAndConflict(t *testing.T) {
	app := bridgeTestApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/memories/m/approve" {
			t.Errorf("unexpected request %s", r.URL)
		}
		http.Error(w, `{"error":"version_conflict"}`, http.StatusConflict)
	}))
	for _, args := range [][2]string{{"STALE", "approve"}, {"CANDIDATE", "approve"}, {"VERIFIED", "approve"}, {"APPROVED", "reject"}, {"CANDIDATE", "archive"}} {
		if err := app.ReviewMemory("m", args[0], args[1], ""); err == nil {
			t.Errorf("accepted invalid decision %v", args)
		}
	}
	if err := app.ApproveMemory("m", 0); err == nil || strings.Contains(err.Error(), "409") {
		t.Fatal("invalid version reached the server")
	}
	if err := app.ApproveMemory("m", 2); err == nil || !strings.Contains(err.Error(), "409 version_conflict") {
		t.Errorf("conflict lost: %v", err)
	}
}

func TestMemoryCurationSuggestions(t *testing.T) {
	app := bridgeTestApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != http.MethodGet || r.URL.Path != "/api/memory/curation" || q.Get("status") != "PENDING" || q.Get("limit") != "200" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		http.Error(w, `{"error":"forbidden"}`, http.StatusForbidden)
	}))
	if _, err := app.CurationSuggestions(); err == nil || !strings.Contains(err.Error(), "403 forbidden") {
		t.Errorf("unexpected curation error %v", err)
	}
}
