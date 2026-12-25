package api

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestReadyzEndpoint(t *testing.T) {
	t.Run("nil check is ready", func(t *testing.T) {
		srv := &Server{}
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
		if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
			t.Fatalf("got %d %q", rec.Code, rec.Body.String())
		}
	})

	t.Run("healthy check returns 200", func(t *testing.T) {
		srv := &Server{ReadyCheck: func(ctx context.Context) error { return nil }}
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
		if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
			t.Fatalf("got %d %q", rec.Code, rec.Body.String())
		}
	})

	t.Run("failing check returns 503 without leaking internals", func(t *testing.T) {
		srv := &Server{ReadyCheck: func(ctx context.Context) error {
			return errors.New("dial tcp 10.0.0.5:5432: secret-dsn")
		}}
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("got status %d want 503", rec.Code)
		}
		if strings.Contains(rec.Body.String(), "secret-dsn") {
			t.Fatalf("readyz leaked internal error: %q", rec.Body.String())
		}
	})
}

func TestProbeDeadlineAndLivenessIsolation(t *testing.T) {
	var logs bytes.Buffer
	checks := 0
	srv := &Server{Log: slog.New(slog.NewTextHandler(&logs, nil)), ReadyCheck: func(ctx context.Context) error {
		checks++
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) >= 3*time.Second {
			t.Error("readiness deadline must fit within kubelet timeout")
		}
		return errors.New("sensitive-dsn")
	}}
	handler := srv.Handler()
	for path, want := range map[string]int{"/healthz": 200, "/readyz": 503} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != want {
			t.Errorf("%s: %d", path, w.Code)
		}
	}
	if checks != 1 || strings.Contains(logs.String(), "sensitive-dsn") {
		t.Fatalf("checks=%d log=%s", checks, logs.String())
	}
}
