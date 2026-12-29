package workapi

import (
	"encoding/json"
	"strings"
	"testing"

	"go-sre-harness/internal/eventing"
)

func TestSignedBatchIntakeAndScopedReadback(t *testing.T) {
	e := newEnv(t)
	t.Setenv("BATCH_KEY", "test-only")
	e.api.Ingestor.Inbox = eventing.InboxPolicy{Async: true, AsyncSources: []string{"probe"}}
	e.api.Ingestor.Sources = map[string]eventing.SourcePolicy{"probe": {Tenants: []string{"t1"}, SecretEnv: "BATCH_KEY", RequireSigned: true}}
	item := func(id, src, subject string) map[string]any {
		return map[string]any{"schema_version": 2, "event_id": id, "source_id": src, "subject_ref": subject, "type": "probe.observation"}
	}
	a, b := item("a", "probe", "service://lab/one"), item("b", "probe", "service://lab/two")
	path := "/api/events?batch=1"
	headers := map[string]string{"Prefer": "respond-async"}
	post := func(body []any, want int) map[string]any {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		headers[eventing.SignatureHeader] = eventing.Sign([]byte("test-only"), raw)
		code, out, h := e.do("POST", path, "t1", "service", body, headers)
		if code != want || code >= 200 && code < 300 && h.Get("Preference-Applied") != "respond-async" {
			t.Fatalf("status=%d body=%v", code, out)
		}
		return out
	}
	if code, _, _ := e.do("POST", path, "t1", "service", []any{a}, headers); code != 403 {
		t.Fatalf("unsigned=%d", code)
	}
	post([]any{}, 400)
	post([]any{a, item("z", "other", "service://lab/one")}, 400)
	post([]any{a, item("z", "probe", "")}, 400)
	post([]any{a, map[string]any{"tenant_id": "t1"}}, 403)
	many := make([]any, 65)
	for i := range many {
		many[i] = a
	}
	post(many, 413)
	if code, _, _ := e.do("POST", path, "t1", "service", []any{a, b}, headers); code != 403 {
		t.Fatalf("signed body changed: %d", code)
	}
	post([]any{a, item("oversize", "probe", strings.Repeat("x", MaxBody))}, 413)
	delete(headers, "Prefer")
	post([]any{a, b}, 400)
	headers["Prefer"] = "respond-async"
	out := post([]any{a, a, b, item("a", "probe", "service://lab/three")}, 207)
	items := out["items"].([]any)
	for i, want := range []int{202, 200, 202, 409} {
		if int(items[i].(map[string]any)["status"].(float64)) != want {
			t.Fatal(items)
		}
	}
	id := func(i int) string { return items[i].(map[string]any)["inbox_id"].(string) }
	if id(0) != id(1) || id(0) == id(2) {
		t.Fatal(items)
	}
	post([]any{a, b}, 200)
	if n, err := e.api.Ingestor.Sweep(t.Context(), 0, 64); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	get := "/api/events?ids=" + strings.Join([]string{id(2), id(1), id(0)}, ",")
	for _, q := range []struct {
		tenant, role, path string
		status             int
	}{{"t2", "viewer", get, 404}, {"t1", "service", get, 403}, {"t1", "viewer", "/api/events?ids=no", 400}, {"t1", "viewer", get, 200}} {
		code, out, _ := e.do("GET", q.path, q.tenant, q.role, nil, nil)
		if code != q.status {
			t.Fatal(code, out)
		}
		if code == 200 {
			rows := out["items"].([]any)
			if len(rows) != 3 {
				t.Fatal(out)
			}
			for i, want := range []string{"b", "a", "a"} {
				row := rows[i].(map[string]any)
				env := row["envelope"].(map[string]any)
				if env["event_id"] != want || env["tenant_id"] != "t1" || env["source"] != "probe" || row["decision"] != "no_rule" || row["state"] != "IGNORED" {
					t.Fatal(rows)
				}
			}
		}
	}
	e.api.Ingestor.Inbox.Tenant.MaxPending = 1
	out = post([]any{item("c", "probe", "service://lab/three"), a, item("d", "probe", "service://lab/three")}, 207)
	for i, want := range []int{202, 200, 429} {
		if int(out["items"].([]any)[i].(map[string]any)["status"].(float64)) != want {
			t.Fatal(out)
		}
	}
}

func TestBatchRequiresEveryEventInScope(t *testing.T) {
	e := newSecEnv(t)
	limited := caller{user: "observer", roles: "service,viewer", scope: `{"event_sources":["probe"],"resources":["service://lab/*"]}`}
	body := func(id, subject string) map[string]any {
		return map[string]any{"schema_version": 2, "event_id": id, "source_id": "probe", "type": "probe.observation", "subject_ref": subject}
	}
	good, bad := body("good", "service://lab/checkout"), body("bad", "service://other/payments")
	if code, _ := e.do(limited, "POST", "/api/events?batch=1", []any{good, bad}, "Prefer", "respond-async"); code != 403 {
		t.Fatalf("scope bypass=%d", code)
	}
	literal := caller{user: "limited", roles: "service", scope: `{"event_sources":["probe"],"resources":["SERVICE://lab/*"]}`}
	if code, _ := e.do(literal, "POST", "/api/events?batch=1", []any{body("normalized", "SERVICE://lab/checkout")}, "Prefer", "respond-async"); code != 403 {
		t.Fatalf("normalized scope bypass=%d", code)
	}
	if a, err := e.store.AuditInbox(t.Context(), "", 10); err != nil || a.Scanned != 0 {
		t.Fatal(a, err)
	}
	ids := make([]string, 0, 2)
	for _, item := range []map[string]any{good, bad} {
		code, row := e.do(caller{user: "operator", roles: "operator"}, "POST", "/api/events", item)
		if code != 202 {
			t.Fatal(code, row)
		}
		ids = append(ids, row["inbox_id"].(string))
	}
	if code, row := e.do(limited, "GET", "/api/events?ids="+strings.Join(ids, ","), nil); code != 403 || row["items"] != nil {
		t.Fatalf("scope leak=%d %v", code, row)
	}
	if e.audit.find("event.ingest", "denied") == nil || e.audit.find("event.read", "denied") == nil {
		t.Fatal("missing denial audit")
	}
}
