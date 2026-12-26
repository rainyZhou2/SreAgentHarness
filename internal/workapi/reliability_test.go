package workapi

import (
	"testing"
	"time"
)

func TestReliabilityAPI(t *testing.T) {
	e := newSecEnv(t)
	writer := caller{user: "ops", roles: "approver", scope: `{"resources":["service://prod/chat"]}`}
	reader := caller{user: "on-call", roles: "viewer"}
	body := map[string]any{"service": "service://prod/chat", "source": "gateway-1", "start": e.now.Add(-time.Hour), "requests": 40, "good_requests": 39, "target_ppm": 999000}
	const post = "/api/reliability/windows"
	const get = "/api/reliability?service=service%3A%2F%2Fprod%2Fchat"
	if code, _ := e.do(reader, "POST", post, body); code != 403 {
		t.Fatal(code)
	}
	body["service"] = "service://prod/other"
	if code, _ := e.do(writer, "POST", post, body); code != 403 {
		t.Fatal(code)
	}
	if code, _ := e.do(writer, "GET", "/api/reliability?service=service://prod/other", nil); code != 403 {
		t.Fatal(code)
	}
	body["service"] = "service://prod/chat"
	body["review"] = map[string]int{"alerts": 4, "reviewed": 4}
	if code, _ := e.do(writer, "POST", post, body); code != 400 {
		t.Fatal(code)
	}
	delete(body, "review")
	delete(body, "good_requests")
	if code, _ := e.do(writer, "POST", post, body); code != 400 {
		t.Fatal(code)
	}
	body["good_requests"] = 39
	body["capacity"] = map[string]int{"ready_rps": 12}
	if code, _ := e.do(writer, "POST", post, body); code != 400 {
		t.Fatal(code)
	}
	delete(body, "capacity")
	body["releases"] = []map[string]any{{"change_id": "v1", "canary": map[string]int{"requests": 90, "good_requests": 60}, "control": map[string]int{"requests": 90}}}
	if code, _ := e.do(writer, "POST", post, body); code != 400 {
		t.Fatal(code)
	}
	delete(body, "releases")
	body["review"] = map[string]int{"alerts": 3, "reviewed": 2, "false_positives": 1, "duplicate_alerts": 4, "incidents": 2, "interventions": 1, "repeat_incidents": 1}
	for _, want := range []int{201, 200} {
		if code, res := e.do(writer, "POST", post, body); code != want || res["created"] != (want == 201) {
			t.Fatal(code, res)
		}
	}
	if e.audit.find("reliability.record", "ok") == nil {
		t.Fatal("missing audit")
	}
	body["good_requests"] = 40
	if code, _ := e.do(writer, "POST", post, body); code != 422 {
		t.Fatal(code)
	}
	if code, res := e.do(reader, "GET", get, nil); code != 200 || res["observed_hours"] != float64(1) || len(res["missing_hours"].([]any)) != 167 {
		t.Fatal(code, res)
	}
	for _, suffix := range []string{"&until=invalid", "&from=2025-01-01T00:00:00Z", "&from=2026-11-09T08:30:00Z", "&until=2026-11-09T10:00:00Z"} {
		if code, _ := e.do(reader, "GET", get+suffix, nil); code != 400 {
			t.Error(code, suffix)
		}
	}
	reader.tenant = "another"
	if code, res := e.do(reader, "GET", get, nil); code != 200 || res["observed_hours"] != float64(0) {
		t.Fatal(code, res)
	}
}
