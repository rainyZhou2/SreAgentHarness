package lifecyclehttp

import (
	"context"
	"encoding/json"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/work"
	"net/http"
	"testing"
)

func TestObservationsBoundToWork(t *testing.T) {
	e := testEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		if json.NewDecoder(r.Body).Decode(&body) != nil || body["work_id"] != "w1" || body["subject"] != "service://lab/catalog" {
			t.Error("wrong work")
		}
		json.NewEncoder(w).Encode(map[string]any{"idempotency_key": r.Header.Get("Idempotency-Key"), "result": map[string]int{"completed": 2}})
	})
	c, err := New(e)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	g := orchestration.LifecycleGrant{Subject: "service://lab/catalog", IncidentTemplate: "incident", IncidentVersion: 3, Target: "route://lab/catalog"}
	w := work.Work{TenantID: "tenant", ID: "w1", Template: work.Template{ID: "incident", Version: 3}, Goal: work.GoalSpec{Success: &outcome.Spec{}, SubjectRefs: []string{g.Subject}}}
	obs := Observations(map[string]Source{"tenant": {Client: c, Grants: []orchestration.LifecycleGrant{g}}}, func(context.Context, string, string) (work.Work, error) { return w, nil })
	info := tools.CallInfo{TenantID: "tenant", WorkID: "w1", AttemptID: "a1"}
	for _, tt := range []struct {
		tenant, body string
		allowed      bool
	}{{"other", "{}", false}, {"tenant", `{"work_id":"w2"}`, false}, {"tenant", "{}", true}} {
		info.TenantID = tt.tenant
		out, err := obs.Fn(tools.WithCallInfo(t.Context(), info), "", json.RawMessage(tt.body))
		if (err == nil) != tt.allowed || tt.allowed && string(out) != `{"completed":2}` {
			t.Fatal(err, string(out))
		}
	}
}
