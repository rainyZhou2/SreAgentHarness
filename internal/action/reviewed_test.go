package action_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/experience"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

func TestReviewedAuthorization(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		ex := &plainExec{name: "cache.flush", kinds: []string{"deployment"}, risk: domain.RiskR2}
		rt := e.runtime(ex)
		rt.Preauthorized = []string{ex.name}
		rt.Reviewed = []string{ex.name}
		rt.Allowed = []string{ex.name}
		rt.Scope = []string{target}
		rt.Recommend = (experience.Advisor{Store: e.store, Clock: e.clock.now}).Match
		create := func() work.Work {
			tpl := work.Template{ID: "checkout", Version: 1, Kind: work.KindIncident, Stages: []work.Stage{
				{ID: "diagnose", Type: work.StageRun, Phase: "investigate", Run: &work.RunSpec{Goal: "diagnose"}},
				{ID: "fix", Type: work.StageAction, Phase: "mitigate", Action: &work.ActionSpec{FromProposal: "diagnose", Allowed: []string{ex.name}}},
			}}
			goal := work.GoalSpec{Intent: "restore", SubjectRefs: []string{target}, Constraints: work.Constraints{ProductionWrites: work.WritesPreauthorized}, Success: &outcome.Spec{AllOf: []outcome.Objective{{ID: "queue", Kind: outcome.KindMetric, Window: cpkit.Duration(time.Minute), Metric: &outcome.MetricExpr{Source: "test", Query: "queue", Aggregate: outcome.AggMax, Operator: "<", Threshold: 10}}}}}
			w, _, err := e.store.CreateWork(e.ctx, work.NewWork{Kind: work.KindIncident, TenantID: e.tn, Title: "checkout", Template: tpl, Goal: goal, Subjects: []work.SubjectLink{{Kind: "subject", ID: target}}, IdempotencyKey: cpkit.NewID(), Now: t0})
			if err != nil {
				t.Fatal(err)
			}
			active, stage := work.StatusActive, 1
			w, err = e.store.ApplyWork(e.ctx, work.Mutation{TenantID: e.tn, WorkID: w.ID, ExpectedVersion: w.Version, Status: &active, Stage: &stage, ClearWake: true, ActorType: "system", ActorID: "test", Now: t0})
			if err != nil {
				t.Fatal(err)
			}
			return w
		}
		propose := func(w work.Work, args string) action.Record {
			r, err := rt.Propose(e.ctx, action.ProposeRequest{TenantID: e.tn, WorkID: w.ID, Generation: w.Generation, RunID: cpkit.NewID(), StageID: "fix", Name: ex.name, Target: target, Args: json.RawMessage(args), ProposedBy: "owner", WritesMode: work.WritesPreauthorized, AllowedTargets: w.Goal.SubjectRefs})
			if err != nil {
				t.Fatal(err)
			}
			return r
		}
		var prior work.Work
		for range 3 {
			w := create()
			r := propose(w, "{}")
			if r.State != action.StateWaitingApproval {
				t.Fatal("insufficient history", r.State, r.Reason)
			}
			r, err := rt.Decide(e.ctx, e.tn, r.ID, "bob", "approve", r.IntentHash, "ok", "owner")
			if err != nil {
				t.Fatal(err)
			}
			r, err = rt.Execute(e.ctx, e.tn, r.ID)
			if err != nil || r.State != action.StateApplied {
				t.Fatal(err, r.State, r.Reason)
			}
			if got, err := rt.VerifyEffect(e.ctx, e.tn, r.ID, t0.Add(time.Minute)); err != nil || got.State != action.StateVerified {
				t.Fatal(got.State, err)
			}
			ev, _, err := e.store.AddEvidence(e.ctx, evidence.Record{TenantID: e.tn, WorkID: w.ID, SourceType: evidence.SourceHuman, SourceRef: "audit://check", Quality: evidence.QualityValid})
			if err != nil {
				t.Fatal(err)
			}
			w, err = e.store.GetWork(e.ctx, e.tn, w.ID)
			if err != nil {
				t.Fatal(err)
			}
			verifying := work.StatusVerifying
			w, err = e.store.ApplyWork(e.ctx, work.Mutation{TenantID: e.tn, WorkID: w.ID, ExpectedVersion: w.Version, Status: &verifying, ActorType: "system", ActorID: "test", Now: t0})
			if err != nil {
				t.Fatal(err)
			}
			done := work.StatusSucceeded
			w, err = e.store.ApplyWork(e.ctx, work.Mutation{TenantID: e.tn, WorkID: w.ID, ExpectedVersion: w.Version, Status: &done, ActorType: "system", ActorID: "test", Now: t0, Outcome: &outcome.Evaluation{SpecHash: w.Goal.Success.Hash(), Verdict: outcome.Satisfied, RawVerdict: outcome.Satisfied, EvaluatedAt: t0, Objectives: []outcome.ObjectiveResult{{ID: "queue", Kind: outcome.KindMetric, Verdict: outcome.Satisfied}}}})
			if err != nil {
				t.Fatal(err)
			}
			d, err := (experience.Source{Ledger: e.store}).Read(e.ctx, w, t0, false)
			if err != nil || d.RecoverySeconds == nil {
				t.Fatal(d, err)
			}
			if _, err := e.store.ReviewIncident(e.ctx, w, "alice", experience.Assessment{Fingerprint: d.Fingerprint, Review: experience.Review{Evidence: ev.ID, Unsafe: []string{}}}); err != nil {
				t.Fatal(err)
			}
			prior = w
		}
		if r := propose(create(), `{"scope":"other"}`); r.State != action.StateWaitingApproval {
			t.Fatal("argument drift")
		}
		r := propose(create(), "{}")
		if r.State != action.StateReady || len(r.ApprovalLog) != 1 || r.ApprovalLog[0].Recommendation == nil {
			t.Fatal("eligible action", r.State, r.Reason)
		}
		replica := *rt
		applied, err := replica.Execute(e.ctx, e.tn, r.ID)
		if err != nil || applied.State != action.StateApplied || ex.count() != 4 {
			t.Fatal(err, applied.State, applied.Reason, ex.count())
		}
		stale := propose(create(), "{}")
		if stale.State != action.StateReady {
			t.Fatal(stale.State)
		}
		_, _, err = e.store.AddEvidence(e.ctx, evidence.Record{TenantID: e.tn, WorkID: prior.ID, SourceType: evidence.SourceHuman, SourceRef: "audit://new", Quality: evidence.QualityValid})
		if err != nil {
			t.Fatal(err)
		}
		rejected, err := rt.Execute(e.ctx, e.tn, stale.ID)
		if !errors.Is(err, action.ErrPrecondition) || rejected.State != action.StateRejected || ex.count() != 4 {
			t.Fatal(err, rejected.State, ex.count())
		}
	})
}
