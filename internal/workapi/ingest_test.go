package workapi

import (
	"context"
	"net/http"
	"testing"
	"time"

	"go-sre-harness/internal/eventing"
)

func TestEventRejectsChangedRedelivery(t *testing.T) {
	e := newEnv(t)
	body := map[string]any{"schema_version": 2, "event_id": "a1", "source_id": "am", "type": "alert.firing", "subject_ref": "service://prod/checkout", "payload": map[string]any{"value": 9007199254740992}}
	if status, _, _ := e.do("POST", "/api/events", "t1", "operator", body, nil); status != http.StatusAccepted {
		t.Fatalf("first=%d", status)
	}
	body["trace_id"] = "different"
	if status, _, _ := e.do("POST", "/api/events", "t1", "operator", body, nil); status != http.StatusOK {
		t.Fatalf("retry=%d", status)
	}
	body["payload"] = map[string]any{"value": 9007199254740993}
	if status, out, _ := e.do("POST", "/api/events", "t1", "operator", body, nil); status != http.StatusConflict || out["code"] != "event_conflict" {
		t.Fatalf("conflict=%d %v", status, out)
	}
}

func TestAsyncEventReceiptWithPendingLimit(t *testing.T) {
	e := newEnv(t)
	headers := map[string]string{"Prefer": "respond-async"}
	body := map[string]any{"schema_version": 2, "event_id": "a1", "source_id": "am", "type": "alert.firing", "subject_ref": "service://prod/checkout"}
	if status, out, _ := e.do("POST", "/api/events", "t1", "operator", body, headers); status != http.StatusAccepted || out["decision"] != "created" {
		t.Fatalf("disabled mode=%d %v", status, out)
	}
	e.api.Ingestor.Inbox = eventing.InboxPolicy{Async: true, Tenant: eventing.IntakeLimits{MaxPending: 1}}
	body["event_id"] = "a2"
	status, out, hdr := e.do("POST", "/api/events", "t1", "operator", body, headers)
	if status != http.StatusAccepted || out["state"] != "NEW" || out["work_id"] != nil || out["received_at"] == nil || hdr.Get("Location") != out["location"] || hdr.Get("Preference-Applied") != "respond-async" {
		t.Fatalf("accepted=%d %v %v", status, out, hdr)
	}
	if status, dup, _ := e.do("POST", "/api/events", "t1", "operator", body, headers); status != 200 || dup["inbox_id"] != out["inbox_id"] {
		t.Fatalf("duplicate under pressure=%d %v", status, dup)
	}
	body["event_id"] = "a3"
	if status, denied, headers := e.do("POST", "/api/events", "t1", "operator", body, headers); status != 429 || headers.Get("Retry-After") == "" || denied["retryable"] != true {
		t.Fatalf("denied=%d %v", status, denied)
	}
	if n, err := e.api.Ingestor.Sweep(t.Context(), 0, 64); n != 1 || err != nil {
		t.Fatalf("processed=%d %v", n, err)
	}
	if code, got, _ := e.do("GET", hdr.Get("Location"), "t1", "viewer", nil, nil); code != 200 || got["state"] != "PROCESSED" || got["work_id"] == nil {
		t.Fatalf("receipt=%d %v", code, got)
	}
	if status, fresh, _ := e.do("POST", "/api/events", "t1", "operator", body, nil); status != 202 || fresh["decision"] != "attached" {
		t.Fatalf("sync after drain=%d %v", status, fresh)
	}
}

func TestReplayInboxRequiresAdminAndDeadState(t *testing.T) {
	e := newEnv(t)
	e.api.Ingestor.Inbox.Async = true
	e.api.Ingestor.MaxAttempts = 1
	env := eventing.Envelope{TenantID: "t1", Source: "am", Type: "alert.firing", SubjectRef: "service://prod/checkout", ID: "one"}
	rec, _, err := e.api.Ingestor.Accept(t.Context(), env, true)
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/events/" + rec.InboxID + "/replay"
	if status, _, _ := e.do("POST", path, "t1", "operator", nil, nil); status != http.StatusForbidden {
		t.Fatalf("operator replay=%d", status)
	}
	if status, _, _ := e.do("POST", path, "t1", "admin", nil, nil); status != http.StatusConflict {
		t.Fatalf("replay of pending event=%d", status)
	}
	if _, err := e.store.DB().Exec("UPDATE event_inbox SET routing_version='retired'"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.api.Ingestor.Sweep(t.Context(), 0, 64); err == nil {
		t.Fatal("stale rules applied")
	}
	if status, _, _ := e.do("POST", path, "t2", "admin", nil, nil); status != http.StatusNotFound {
		t.Fatalf("tenant leak=%d", status)
	}
	if status, out, _ := e.do("POST", path, "t1", "admin", nil, nil); status != http.StatusAccepted || out["inbox_id"] != rec.InboxID {
		t.Fatalf("replay=%d %v", status, out)
	}
	if n, err := e.api.Ingestor.Sweep(t.Context(), 0, 64); err != nil || n != 1 {
		t.Fatalf("recovery n=%d err=%v", n, err)
	}
}

func TestAsyncNativeSourceRollout(t *testing.T) {
	e := newEnv(t)
	e.api.Ingestor.Inbox = eventing.InboxPolicy{Async: true, AsyncSources: []string{"am"}}
	e.api.Sources = map[string]Normalizer{"am": func(context.Context, string, http.Header, []byte, time.Time) ([]eventing.Envelope, error) {
		return []eventing.Envelope{{ID: "a", Source: "am", Type: "alert.firing", SubjectRef: "service://prod/web"}}, nil
	}}
	hdr := map[string]string{"Prefer": "respond-async"}
	status, out, headers := e.do("POST", "/api/sources/am/events", "t1", "service", nil, hdr)
	if status != 202 || headers.Get("Preference-Applied") != "respond-async" {
		t.Fatalf("native=%d %+v", status, out)
	}
	item := out["events"].([]any)[0].(map[string]any)
	if item["location"] == nil || item["received_at"] == nil || item["state"] != "NEW" {
		t.Fatal(item)
	}
	body := map[string]any{"schema_version": 2, "event_id": "b", "source_id": "other", "type": "alert.firing", "subject_ref": "service://prod/checkout"}
	if status, out, headers := e.do("POST", "/api/events", "t1", "service", body, hdr); status != 202 || headers.Get("Preference-Applied") != "" || out["decision"] != "created" {
		t.Fatalf("excluded source=%d %v", status, out)
	}
}
