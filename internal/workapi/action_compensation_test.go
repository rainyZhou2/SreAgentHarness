package workapi

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/work"
)

type verifiedCompensation struct{ stubExec }

func (f verifiedCompensation) Descriptor() action.Descriptor {
	d := f.stubExec.Descriptor()
	d.SupportsRollback, d.Compensation = true, d.Name
	return d
}

func (verifiedCompensation) PlanCompensation(context.Context, action.Record) (action.CompensationPlan, error) {
	return action.CompensationPlan{Args: json.RawMessage(`{"to_image":"checkout:v2"}`),
		TargetUID: "deployment-uid", TargetVersion: "2"}, nil
}

func (verifiedCompensation) Inspect(context.Context, action.Plan) (action.InspectResult, error) {
	applied := true
	return action.InspectResult{Applied: &applied}, nil
}

func TestCompensationAPIResumesOnlyTheApprovedAction(t *testing.T) {
	e := newSecEnv(t)
	ex := verifiedCompensation{stubExec{risk: domain.RiskR2}}
	e.rt.Registry = action.NewRegistry()
	if err := e.rt.Registry.Register(ex); err != nil {
		t.Fatal(err)
	}
	const target = "deployment://prod/checkout"
	stage := work.Stage{ID: "mitigate", Type: work.StageAction, Phase: "mitigate", OnFailure: work.OnFailBlock,
		Action: &work.ActionSpec{Name: ex.Descriptor().Name, Target: target}}
	w, _, err := e.store.CreateWork(e.ctx, work.NewWork{TenantID: "t1", Kind: work.KindIncident, Title: "work",
		Goal:           work.GoalSpec{Intent: "mitigate", SubjectRefs: []string{target}},
		Template:       work.Template{ID: "compensation", Version: 1, Kind: work.KindIncident, Stages: []work.Stage{stage}},
		IdempotencyKey: cpkit.NewID(), Now: e.now})
	if err != nil {
		t.Fatal(err)
	}
	original, err := e.rt.Propose(e.ctx, action.ProposeRequest{TenantID: "t1", WorkID: w.ID, StageID: stage.ID,
		Generation: w.Generation, Name: ex.Descriptor().Name, Target: target, ProposedBy: "owner"})
	if err != nil {
		t.Fatal(err)
	}
	original.State, original.DispatchClass = action.StateDegraded, action.ConfirmedApplied
	if _, err := e.store.UpdateAction(e.ctx, original, original.Version); err != nil {
		t.Fatal(err)
	}
	active, blocked := work.StatusActive, work.StatusBlocked
	stageState, _ := json.Marshal(map[string]any{"action_id": original.ID, "stage_id": stage.ID, "generation": w.Generation})
	if _, err := e.store.ApplyWork(e.ctx, work.Mutation{TenantID: "t1", WorkID: w.ID, Status: &active,
		StageState: stageState, ActorType: "system"}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.store.ApplyWork(e.ctx, work.Mutation{TenantID: "t1", WorkID: w.ID, Status: &blocked, ClearWake: true,
		ActorType: "system"}); err != nil {
		t.Fatal(err)
	}
	url := "/api/actions/" + original.ID + "/compensate"
	if code, _ := e.do(caller{user: "viewer", roles: "viewer"}, http.MethodPost, url, nil); code != http.StatusForbidden {
		t.Fatalf("viewer compensation: %d", code)
	}
	if code, _ := e.do(caller{user: "op", roles: "operator", scope: `{"resources":["deployment://prod/other"]}`}, http.MethodPost, url, nil); code != http.StatusForbidden {
		t.Fatalf("out-of-scope compensation: %d", code)
	}
	code, body := e.do(caller{user: "op", roles: "operator"}, http.MethodPost, url, nil)
	if code != http.StatusOK || body["state"] != string(action.StateWaitingApproval) {
		t.Fatalf("compensate: %d %v", code, body)
	}
	id := body["id"].(string)
	orchestrator := &orchestration.Orchestrator{Store: e.store, Actions: e.rt, Owner: "test-replica", Clock: e.rt.Clock}
	if _, err := orchestrator.Tick(e.ctx); err != nil {
		t.Fatal(err)
	}
	got, err := e.store.GetAction(e.ctx, "t1", id)
	if err != nil || got.State != action.StateWaitingApproval {
		t.Fatalf("action ran without approval: %s %v", got.State, err)
	}
	if code, body := e.do(caller{user: "reviewer", roles: "approver"}, http.MethodPost, "/api/actions/"+id+"/approve",
		map[string]string{"decision": "approve", "intent_hash": got.IntentHash}); code != http.StatusOK {
		t.Fatalf("approve: %d %v", code, body)
	}
	if _, err := orchestrator.Tick(e.ctx); err != nil {
		t.Fatal(err)
	}
	updated, err := e.store.GetAction(e.ctx, "t1", original.ID)
	if err != nil || updated.State != action.StateCompensated {
		t.Fatalf("original: %s %v", updated.State, err)
	}
	w, err = e.store.GetWork(e.ctx, "t1", w.ID)
	if err != nil || w.Status != work.StatusBlocked {
		t.Fatalf("compensation closed the incident: %s %v", w.Status, err)
	}
}
