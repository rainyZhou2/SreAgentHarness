package workengine

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

func TestDelegatedReviewScope(t *testing.T) {
	now := time.Now()
	d := action.FieldDiff{Field: "data.route", Before: "a", After: "b"}
	ref := "configmap://ns/sample"
	grant := ReviewGrant{TemplateVersion: 1, ActionVersion: "1", Tenant: "t",
		Template: "incident", Stage: "mitigate", Action: "config.transition", Target: ref, Diff: d}
	w := work.Work{ID: "w", TenantID: "t", Status: work.StatusWaiting, Generation: 1,
		StageState: json.RawMessage(`{"stage_id":"mitigate","generation":1,"action_id":"a"}`),
		Template:   work.Template{RequireMachineSuccess: true, Version: 1, ID: "incident", Stages: []work.Stage{{ID: "mitigate", Type: work.StageAction, Action: &work.ActionSpec{Name: grant.Action}}}},
		Goal:       work.GoalSpec{Success: &outcome.Spec{AllOf: []outcome.Objective{{ID: "available", Kind: outcome.KindState, State: &outcome.StateExpr{Predicate: "healthy", Equals: "yes"}}}}, SubjectRefs: []string{ref}, Constraints: work.Constraints{ProductionWrites: work.WritesApprovalRequired}}}
	a := action.Record{Plan: action.Plan{ID: "a", TenantID: "t", WorkID: "w", StageID: "mitigate", Generation: 1, ActionName: grant.Action, ActionVersion: "1", TargetRef: ref, TargetUID: "u", TargetVersion: "3", IntentHash: "hash", Risk: domain.RiskR2, Approvals: 1, ExpiresAt: now.Add(time.Hour)}, State: action.StateWaitingApproval,
		Preflight: &action.PreflightResult{Allowed: true, Preview: &action.ChangePreview{Diffs: []action.FieldDiff{d}}}}
	obs := ReviewEvidence{ObservedAt: now, Data: json.RawMessage(`{"samples":10}`)}
	if !grant.permits(w, a, obs, now) {
		t.Fatal("valid approval request")
	}
	reviewer := ModelReviewer{Gateway: new(gateway.Gateway), Alias: "review", Actor: "reviewer", Grants: []ReviewGrant{grant}, RequireCorrectionTrial: true}
	w.Kind = work.KindIncident
	a.CreatedAt = now.Add(-time.Minute)
	if grant.SupportsTrial(w, a, obs, now) {
		t.Fatal("missing trial")
	}
	arm := evidence.TrialArm{Value: "b", Unit: "one", Samples: 20, Input: "sha256:" + strings.Repeat("a", 64), Digest: "sha256:" + strings.Repeat("b", 64)}
	control := arm
	control.Value, control.Unit, control.Failures, control.Digest = "a", "two", 10, "sha256:"+strings.Repeat("c", 64)
	proof := obs
	proof.Trial = &ReviewTrial{ActionID: a.ID, IntentHash: a.IntentHash, TargetUID: a.TargetUID, TargetVersion: a.TargetVersion, Diff: d, Exposures: 10,
		Trial: evidence.MatchedTrial{Start: now.Add(-10 * time.Second), End: now.Add(-time.Second), Candidate: arm, Control: control}}
	if !grant.SupportsTrial(w, a, proof, now) || grant.SupportsTrial(w, a, proof, now.Add(time.Minute)) {
		t.Fatal("expected only fresh, scoped trial")
	}
	wrong := grant
	wrong.Diff.After = "other"
	if wrong.SupportsTrial(w, a, proof, now) {
		t.Fatal("trial reused for different transition")
	}
	proof.Trial.TargetVersion = "stale"
	if grant.SupportsTrial(w, a, proof, now) {
		t.Fatal("trial reused for different target version")
	}
	if !reviewer.permits(w, a, obs) {
		t.Fatal("incident relief rejected")
	}
	correction := w
	correction.Kind = work.KindChange
	if reviewer.permits(correction, a, obs) {
		t.Fatal("missing mandatory candidate evidence")
	}
	reviewer.RequireCorrectionTrial = false
	if !reviewer.permits(correction, a, obs) {
		t.Fatal("legacy review authority rejected")
	}
	a.ApprovalLog = []action.Approval{{ApproverID: reviewer.Actor}}
	if reviewer.permits(w, a, obs) {
		t.Fatal("duplicate vote allowed")
	}
	a.ApprovalLog = nil
	for i := range 16 {
		b, x, g, v := a, w, grant, obs
		switch i {
		case 0:
			b.Generation++
		case 1:
			x.Status = work.StatusSuspended
		case 2:
			x.TenantID = "other"
		case 3:
			b.TargetUID = ""
		case 4:
			g.Diff.After = "different"
		case 5:
			v.ObservedAt = now.Add(-time.Minute)
		case 6:
			b.Risk = domain.RiskR3
		case 7:
			x.Goal.Constraints.ProductionWrites = work.WritesForbidden
		case 12:
			b.ActionVersion = "2"
		case 13:
			x.Template.Version++
		case 14:
			x.Goal.Success = nil
		case 15:
			v.Data = json.RawMessage(`{ }`)
		case 9:
			x.StageState = nil
		case 10:
			b.ID = "other"
		case 11:
			v.Data = json.RawMessage(`{"samples":0,"samples":10}`)
		case 8:
			b.State = action.StateReady
		}
		if g.permits(x, b, v, now) {
			t.Fatalf("accepted %d", i)
		}
	}
}

func TestModelVote(t *testing.T) {
	resp := gateway.Response{FinishReason: "end_turn", Text: `{"decision":"approve","intent_hash":"h","reason":"evidence"}`}
	if _, err := decodeVote(resp, "h"); err != nil {
		t.Fatal(err)
	}
	if _, err := decodeVote(resp, "other"); err == nil {
		t.Fatal("wrong intent")
	}
	for _, s := range []string{`{"decision":"approve","intent_hash":"h"}`, `{"decision":"approve","intent_hash":"h","reason":" ","decision":"reject"}`, `{"decision":"dispatch","intent_hash":"h","reason":"ok"}`} {
		resp.Text = s
		if _, err := decodeVote(resp, "h"); err == nil {
			t.Fatal(s)
		}
	}
}
