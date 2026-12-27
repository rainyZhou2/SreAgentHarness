package workapi

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/work"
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
	id := body["id"].(string)
	current, state, err := e.store.ApplyDuty(t.Context(), work.Mutation{TenantID: "t", WorkID: id, ActorType: "system", ActorID: "sender", ExpectedVersion: 5, Now: time.Now()}, duty.Input{System: true, Claim: "lease", Command: duty.Command{Operation: "tick", Generation: 1}})
	if err != nil || state.Notice.Status != "sending" {
		t.Fatal(state, err)
	}
	cancelled := work.StatusCancelled
	closeTime := current.UpdatedAt.Truncate(time.Microsecond).Add(987 * time.Nanosecond)
	closed, err := e.store.ApplyWork(t.Context(), work.Mutation{TenantID: "t", WorkID: id, ActorType: "user", ActorID: "alice", Status: &cancelled, ExpectedVersion: current.Version, Now: closeTime})
	if err != nil {
		t.Fatal(err)
	}
	checks := func() bool {
		return slices.Contains(view()["handoff"].(map[string]any)["checks"].([]any), any("RECONCILE_NOTICE"))
	}
	if !checks() {
		t.Error("missing notification reconciliation after incident close")
	}
	resolve := duty.Command{Operation: "resolve_notice", Generation: 1, Ref: publish.Ref, Resolution: "delivered"}
	ver := int(closed.Version)
	cmd("bob", "operator", "no-grant", ver, resolve, 403)
	cmd("alice", "operator,approver", "author", ver, resolve, 403)
	cmd("bob", "operator,approver", "closed-publish", ver, publish, 409)
	e.store.IncidentPolicies = nil
	cmd("bob", "operator,approver", "confirm", ver, resolve, 200)
	cmd("bob", "operator,approver", "confirm", ver, resolve, 200)
	after, err := e.store.GetWork(t.Context(), "t", id)
	if err != nil {
		t.Fatal(err)
	}
	if checks() || after.Status != work.StatusCancelled || after.Version != closed.Version+1 || closed.ClosedAt == nil || after.ClosedAt == nil || !after.ClosedAt.Equal(*closed.ClosedAt) {
		t.Fatalf("notice reconciliation: status=%s version=%d -> %d closed_at=%v -> %v", after.Status, closed.Version, after.Version, closed.ClosedAt, after.ClosedAt)
	}
}
