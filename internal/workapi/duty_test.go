package workapi

import (
	"fmt"
	"testing"
	"time"

	"go-sre-harness/internal/incident/duty"
)

func TestIncidentDutyCommands(t *testing.T) {
	e := newEnv(t)
	subject := "service://prod/search"
	policies, err := duty.Compile([]duty.Policy{{Tenant: "t", Subject: subject, EscalateTo: "on-call", AckSeconds: 60, HandoffSeconds: 60, UpdateSeconds: 900, Levels: []duty.Level{{Name: "normal"}, {Name: "major", MinBPS: 250}}, RelayURL: "https://relay.example/notice"}})
	if err != nil {
		t.Fatal(err)
	}
	e.store.IncidentPolicies = policies
	code, body, _ := e.do("POST", "/api/works", "t", "operator", map[string]any{"kind": "incident", "goal": map[string]any{"intent": "private customer", "subject_refs": []string{subject}}}, map[string]string{"Idempotency-Key": "new"})
	if code != 201 {
		t.Fatal(code, body)
	}
	path := "/api/works/" + body["id"].(string)
	cmd := func(actor, roles, key string, v int, op duty.Command, want int) {
		t.Helper()
		code, res, _ := e.do("POST", path+"/commands", "t", roles, map[string]any{"type": "incident", "payload": map[string]any{"incident": op}}, map[string]string{"X-User": actor, "Idempotency-Key": key, "If-Match": fmt.Sprint(v)})
		if code != want {
			t.Fatalf("%s %s got %d %v", op.Operation, key, code, res)
		}
	}
	view := func() map[string]any {
		code, v, _ := e.do("GET", path+"/view", "t", "viewer", nil, nil)
		if code != 200 {
			t.Fatal(code, v)
		}
		return v["incident"].(map[string]any)
	}
	claim := duty.Command{Operation: "claim", Role: "commander", Generation: 1}
	cmd("alice", "viewer", "a", 1, claim, 403)
	cmd("alice", "operator", "a", 1, claim, 200)
	cmd("alice", "operator", "a", 1, claim, 200)
	cmd("bob", "operator", "a", 1, claim, 422)
	cmd("bob", "operator", "b", 1, claim, 412)
	symptom := time.Now().UTC().Add(-time.Minute)
	detected := symptom.Add(5 * time.Second)
	cmd("alice", "operator", "c", 2, duty.Command{Operation: "measure", Generation: 1, Impact: &duty.Impact{Total: 100, Affected: 3, FirstSymptomAt: &symptom, DetectedAt: &detected}}, 200)
	v := view()
	if v["duty"].(map[string]any)["severity"] != "major" || v["symptom_seconds"].(map[string]any)["detection"] != float64(5) {
		t.Fatal(v)
	}
	cmd("alice", "operator", "d", 3, duty.Command{Operation: "draft", Generation: 1, Template: "investigating"}, 200)
	n := view()["duty"].(map[string]any)["notice"].(map[string]any)
	publish := duty.Command{Operation: "publish", Generation: 1, Ref: n["id"].(string)}
	cmd("alice", "approver,operator", "e", 4, publish, 403)
	cmd("bob", "operator", "e", 4, publish, 403)
	cmd("bob", "operator,approver", "e", 4, publish, 200)
	cmd("bob", "operator", "e", 4, publish, 403)
	cmd("alice", "operator", "stale", 5, duty.Command{Operation: "claim", Generation: 2, Role: "operations"}, 409)
	cmd("alice", "operator", "system", 5, duty.Command{Operation: "tick", Generation: 1}, 403)
}
