package orchestration

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/runbook"
	"go-sre-harness/internal/work"
)

// §12.3: every follow-up becomes a tracked Work, once.
func TestImprovementWorksAreDurableAndIdempotent(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	src := h.create("mitigate", nil)
	due := h.clock.Now().Add(time.Hour)
	items := []Improvement{{Due: &due, Success: improvementSpec(), Title: "Add a P99 burn-rate alert", Why: "the incident was found by a customer", Priority: "high", Owner: "team-search"},
		{Title: "Fix HPA requests", Priority: "low"}}
	if _, err := h.svc.CreateImprovements(h.ctx, src, "alice", items); err == nil {
		t.Fatal("improvements need a closed source Work")
	}
	if _, err := h.command(src.ID, work.CmdCancel, nil); err != nil {
		t.Fatal(err)
	}
	src, _ = h.store.GetWork(h.ctx, "t1", src.ID)
	first, err := h.svc.CreateImprovements(h.ctx, src, "alice", items)
	if err != nil || len(first) != 2 {
		t.Fatalf("create: %v", err)
	}
	again, err := h.svc.CreateImprovements(h.ctx, src, "alice", items)
	if err != nil || again[0].ID != first[0].ID || again[1].ID != first[1].ID {
		t.Fatalf("asking twice must return the same Works: %v", err)
	}
	w := first[0]
	if w.Queue != work.QueueBackground || w.Goal.Labels["source_work"] != src.ID || w.Goal.Labels["owner"] != "team-search" ||
		w.Goal.Constraints.ProductionWrites != work.WritesApprovalRequired || w.Priority <= first[1].Priority || w.Status.Terminal() {
		t.Fatalf("improvement Work: %+v", w)
	}
	past := h.clock.Now().Add(-time.Hour)
	if _, err := h.svc.CreateImprovements(h.ctx, src, "alice", []Improvement{{Title: "x", Due: &past}}); err == nil {
		t.Fatal("a due date in the past must be refused")
	}
}

func TestRouteIntent(t *testing.T) {
	for text, want := range map[string]work.Kind{
		"给搜索增加 P99 告警规则":           work.KindMonitoring,
		"评估这次扩容成本":                 work.KindCapacity,
		"发布后观察 30 分钟":              work.KindChange,
		"检查 H200 卡健康":              work.KindAIInfra,
		"排查 Redis 超时":              work.KindIncident,
		"紧急回滚这次发布":                 work.KindIncident,
		"investigate checkout 5xx": work.KindIncident,
	} {
		if got := RouteIntent(text); !got.NeedsWork || got.Kind != want || got.Writes == work.WritesPreauthorized {
			t.Errorf("%q: %+v, want %s", text, got, want)
		}
	}
	if got := RouteIntent("what does the search service do?"); got.NeedsWork {
		t.Fatalf("a plain question needs no Work: %+v", got)
	}
	if got := RouteIntent("排查 Redis 超时"); got.Writes != work.WritesForbidden {
		t.Fatalf("an investigation starts read-only: %+v", got)
	}
}

// §12.2: an expired or unrehearsed runbook does not carry a production
// action; a fit one does, and the execution lands in its track record.
func TestRunbookGatesActionStage(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	tpl := mitigateTemplate()
	tpl.ID, tpl.Runbook = "rb-mitigate", &work.RunbookRef{ID: "incident.checkout-5xx"}
	h.withTemplates(tpl)
	spec := runbook.Spec{ID: "incident.checkout-5xx", Version: 1, Owner: "team-checkout",
		AppliesTo: runbook.AppliesTo{CompatibleActions: []string{"deployment.rollback"}},
		Safety:    runbook.Safety{HumanApproval: true, RehearsalRequired: true, ExpireAfter: cpkit.Duration(90 * 24 * time.Hour)},
		Lifecycle: runbook.Lifecycle{TemplateID: "rb-mitigate"}}
	if _, err := h.store.PutRunbook(h.ctx, "t1", spec, runbook.Active, 0); err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now()
	for _, pred := range []string{"image", "generation"} {
		_ = pred
	}
	run := func() work.Work {
		w := h.create("rb-mitigate", nil)
		h.tick(1)
		h.runs.finishAll(map[string]any{"answer": "roll back", "proposed_action": map[string]any{"action": "deployment.rollback",
			"target": "deployment://prod/checkout", "args": map[string]any{"to": "v1"}}}, true)
		h.tick(3)
		got, _ := h.store.GetWork(h.ctx, "t1", w.ID)
		return got
	}
	w := run()
	if w.Status != work.StatusBlocked || !strings.Contains(w.Reason, "never rehearsed") || h.exec.calls != 0 {
		t.Fatalf("an unrehearsed runbook must not act: %s %q calls=%d", w.Status, w.Reason, h.exec.calls)
	}
	if _, err := h.store.RecordRehearsal(h.ctx, "t1", spec.ID, 1, now, &runbook.Approval{Approver: "sre-lead", At: now}); err != nil {
		t.Fatal(err)
	}
	w = run()
	if w.Status == work.StatusBlocked && strings.Contains(w.Reason, "runbook") {
		t.Fatalf("a fit runbook must pass the gate: %q", w.Reason)
	}
	if h.exec.calls != 1 {
		t.Fatalf("the action runs once under a fit runbook: %d", h.exec.calls)
	}
	h.clock.Add(100 * 24 * time.Hour)
	rb, _ := h.store.GetRunbook(h.ctx, "t1", spec.ID, 0)
	if probs := rb.Problems("deployment.rollback", h.clock.Now()); len(probs) == 0 {
		t.Fatal("a runbook past its validity must report it")
	}
	if probs := rb.Problems("node.drain", now); len(probs) != 1 || !strings.Contains(probs[0], "not one runbook") {
		t.Fatalf("an action the runbook was not written for: %v", probs)
	}
}

func improvementSpec() *outcome.Spec {
	return &outcome.Spec{AllOf: []outcome.Objective{{ID: "image", Kind: outcome.KindState, TargetRef: "deployment://prod/checkout", State: &outcome.StateExpr{Predicate: "image", Equals: "v1"}, Freshness: cpkit.Duration(time.Minute)}}}
}
func TestImprovementContractAndAtomicBatch(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	src, err := h.command(h.create("mitigate", nil).ID, work.CmdCancel, nil)
	if err != nil {
		t.Fatal(err)
	}
	due := h.clock.Now().Add(time.Hour)
	first := Improvement{Title: "first", Owner: "ops", Due: &due}
	badTarget := improvementSpec()
	badTarget.AllOf[0].TargetRef = "deployment://prod/other"
	for _, bad := range []Improvement{
		{Title: "high", Priority: "HIGH", Owner: "ops", Due: &due},
		{Title: "prod", Risk: domain.RiskR2, Owner: "ops", Due: &due},
		{Title: "unsafe", Priority: "high", Owner: "ops", Due: &due, Success: &outcome.Spec{AllOf: []outcome.Objective{{ID: "signoff", Kind: outcome.KindHuman}}}},
		{Title: "missing", Priority: "high", Success: improvementSpec()},
		{Title: "scope", Owner: "ops", Due: &due, Success: badTarget},
		{Title: "bad", Risk: "unknown"}, {Title: "bad", Priority: "h1gh"}, first,
	} {
		if got, err := h.svc.CreateImprovements(h.ctx, src, "alice", []Improvement{first, bad}); !errors.Is(err, work.ErrInvalid) || len(got) > 0 {
			t.Fatalf("bad item %+v: %v %v", bad, got, err)
		}
	}
	if related, err := h.store.PostmortemsFor(h.ctx, "t1", src.ID); err != nil || len(related) != 0 {
		t.Fatalf("partial batch %+v %v", related, err)
	}
	if _, err := h.svc.CreateImprovements(h.ctx, src, "alice", []Improvement{first}); err != nil {
		t.Fatal(err)
	}
	first.Title = "  FIRST  "
	if replay, err := h.svc.CreateImprovements(h.ctx, src, "alice", []Improvement{first}); err != nil || len(replay) != 1 || replay[0].Title != "first" {
		t.Errorf("title case retry must preserve original receipt: %v", err)
	}
	changed := src
	changed.Goal.SubjectRefs = []string{"deployment://other/checkout"}
	if _, err := h.svc.CreateImprovements(h.ctx, changed, "alice", []Improvement{{Title: "out-of-scope"}}); !errors.Is(err, work.ErrInvalid) {
		t.Errorf("unbound source scope: %v", err)
	}
	first.Owner = "other"
	if _, err := h.svc.CreateImprovements(h.ctx, src, "alice", []Improvement{{Title: "second"}, first}); !errors.Is(err, work.ErrIdempotencyConflict) {
		t.Fatal(err)
	}
	if related, err := h.store.PostmortemsFor(h.ctx, "t1", src.ID); err != nil || len(related) != 1 {
		t.Fatalf("partial commit %+v %v", related, err)
	}
}
func TestImprovementDeadlineAndReopen(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	src, err := h.command(h.create("mitigate", nil).ID, work.CmdCancel, nil)
	if err != nil {
		t.Fatal(err)
	}
	due := h.clock.Now().Add(time.Hour)
	items := []Improvement{{Title: "high", Owner: "alice", Due: &due, Risk: domain.RiskR3, Success: improvementSpec()}}
	got, err := h.svc.CreateImprovements(h.ctx, src, "alice", items)
	if err != nil {
		t.Fatal(err)
	}
	w := got[0]
	if _, err := h.command(w.ID, work.CmdReplan, CommandPayload{Goal: &work.GoalSpec{Intent: "bypass"}}); err == nil {
		t.Fatal("removed acceptance")
	}
	amended, err := w.Reassign(&work.Assignment{Generation: w.Generation, Owner: "bob", Due: due}, h.clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	gen := w.Generation + 1
	m := work.Mutation{Goal: &amended, Generation: &gen, Command: &work.CommandRecord{Type: work.CmdReassign}}
	if err := w.CheckImprovementMutation(m, h.clock.Now()); err != nil {
		t.Fatal(err)
	}
	amended.Labels["risk"] = "R0"
	amended.Success = nil
	if err := w.CheckImprovementMutation(m, h.clock.Now()); !errors.Is(err, work.ErrInvalid) {
		t.Error("assignment changed acceptance", err)
	}
	h.clock.Add(time.Hour)
	r := Reconciler{Store: h.store, Clock: h.clock.Now}
	for range 2 {
		if err := r.escalateImprovements(h.ctx); err != nil {
			t.Fatal(err)
		}
	}
	w, err = h.store.GetWork(h.ctx, "t1", w.ID)
	if err != nil || !w.ImprovementOverdue(h.clock.Now()) || count(h.events(w.ID), "improvement.overdue") != 1 {
		t.Fatalf("escalation %v %v", h.events(w.ID), err)
	}
	if _, err := h.command(w.ID, work.CmdConfirm, CommandPayload{Verdict: "yes"}); err == nil {
		t.Fatal("overdue confirmation")
	}
	command := func(typ, owner, key string) (work.Work, error) {
		b, _ := json.Marshal(CommandPayload{Assignment: &work.Assignment{Generation: w.Generation, Owner: owner, Due: h.clock.Now().Add(time.Hour)}})
		return h.svc.Command(h.ctx, CommandRequest{TenantID: "t1", WorkID: w.ID, ActorID: "admin", Approver: true, ExpectedVersion: w.Version, Type: typ, Payload: b, IdempotencyKey: key})
	}
	if _, err := command(work.CmdReassign, "Alice", "same"); err == nil {
		t.Fatal("retained overdue owner")
	}
	assigned, err := command(work.CmdReassign, "bob", "change")
	if err != nil || assigned.Goal.Labels["owner"] != "bob" || assigned.Generation != 2 || !assigned.MachineSuccess() {
		t.Fatalf("assignment %+v %v", assigned, err)
	}
	if retry, err := command(work.CmdReassign, "bob", "change"); err != nil || retry.Version != assigned.Version {
		t.Fatalf("replay %v", err)
	}
	if _, err := command(work.CmdReassign, "carol", "stale"); err == nil {
		t.Fatal("stale version accepted")
	}
	w, err = h.command(w.ID, work.CmdCancel, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.command(w.ID, work.CmdReopen, nil); err == nil {
		t.Fatal("reopened without owner")
	}
	if _, err := command(work.CmdReopen, "bob", "old"); err == nil {
		t.Fatal("reused owner on reopen")
	}
	if next, err := command(work.CmdReopen, "carol", "open"); err != nil || next.Generation != 3 || next.Goal.Labels["owner"] != "carol" || !next.MachineSuccess() {
		t.Fatalf("reopen %+v %v", next, err)
	}
}
