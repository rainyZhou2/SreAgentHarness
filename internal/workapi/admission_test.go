package workapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/admission"
	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/eventing"
)

func TestWebhookAdmissionFailure(t *testing.T) {
	e := newEnv(t)
	e.api.Sources = map[string]Normalizer{"am": func(context.Context, string, http.Header, []byte, time.Time) ([]eventing.Envelope, error) {
		return []eventing.Envelope{{ID: "a1", Source: "am", Type: "alert.firing", SubjectRef: "service://prod/web"}}, nil
	}}
	policy := admission.New(time.Minute, 1, func(error) bool { return false }, nil)
	ctx, cancel := policy.Begin(auth.WithPrincipal(t.Context(), auth.Principal{Tenant: "t", Subject: "bot", Roles: []auth.Role{auth.Service}}))
	cancel()
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/sources/am/events", nil)
	r.SetPathValue("source", "am")
	w := httptest.NewRecorder()
	e.api.sourceEvents(w, r)
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" || !strings.Contains(w.Body.String(), `"failed":1`) || strings.Contains(w.Body.String(), "inbox_id") {
		t.Errorf("webhook admission failure: %d %s", w.Code, w.Body.String())
	}
}

func TestWebhookDatabaseErrorIsRedacted(t *testing.T) {
	e := newEnv(t)
	e.api.Sources = map[string]Normalizer{"am": func(context.Context, string, http.Header, []byte, time.Time) ([]eventing.Envelope, error) {
		return []eventing.Envelope{{ID: "a1", Source: "am", Type: "alert.firing", SubjectRef: "service://prod/web"}}, nil
	}}
	if err := e.store.Close(); err != nil {
		t.Fatal(err)
	}
	code, body, _ := e.do(http.MethodPost, "/api/sources/am/events", "t", "service", nil, nil)
	if code != http.StatusInternalServerError || body["failed"] != float64(1) {
		t.Fatalf("server failure classified as user input: %d %v", code, body)
	}
	item := body["events"].([]any)[0].(map[string]any)
	if item["error"] != "internal error" || item["inbox_id"] != nil {
		t.Errorf("leaked database details: %v", item)
	}
}
