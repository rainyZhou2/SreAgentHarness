package action_test

import (
	"errors"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/work"
)

func TestReviewVoteFencedByHumanAndWorkVersion(t *testing.T) {
	forEachStore(t, func(t *testing.T, e *env) {
		rt := e.runtime(e.deploy("deployment.rollback", domain.RiskR2))
		rt.RequireDistinctApprover = true
		id := e.work()
		e.observe("checkout:v2", 1, e.clock.now())
		a := e.propose(rt, id, "deployment.rollback", "checkout:v1")
		claimed, err := e.store.ClaimReview(e.ctx, e.tn, a.ID, a.Version)
		if err != nil {
			t.Fatal(err)
		}
		w, err := e.store.GetWork(e.ctx, e.tn, id)
		if err != nil {
			t.Fatal(err)
		}
		vote := action.ReviewedDecision{ActionVersion: claimed.Version, WorkVersion: w.Version, Approver: "reviewer", WorkOwner: "work-owner", Decision: "approve", IntentHash: a.IntentHash, ReviewDigest: cpkit.MustHash("observed")}
		if err := e.store.WakeWork(e.ctx, e.tn, id, "change", "system", "test", nil); err != nil {
			t.Fatal(err)
		}
		if _, err := rt.DecideReviewed(e.ctx, e.tn, a.ID, vote); !errors.Is(err, action.ErrVersionConflict) {
			t.Fatal("stale Work vote", err)
		}
		human, err := rt.Decide(e.ctx, e.tn, a.ID, "oncall", "reject", a.IntentHash, "conflict", "work-owner")
		if err != nil || human.State != action.StateRejected {
			t.Fatalf("manual rejection: %v %v", human.State, err)
		}
		vote.WorkVersion++
		if _, err := rt.DecideReviewed(e.ctx, e.tn, a.ID, vote); !errors.Is(err, action.ErrVersionConflict) {
			t.Fatal("stale action vote", err)
		}
		b := e.propose(rt, id, "deployment.rollback", "checkout:v0")
		owned, err := e.store.ClaimReview(e.ctx, e.tn, b.ID, b.Version)
		if err != nil {
			t.Fatal(err)
		}
		vote.ActionVersion = owned.Version
		vote.IntentHash = b.IntentHash
		current, err := e.store.GetWork(e.ctx, e.tn, id)
		if err != nil {
			t.Fatal(err)
		}
		vote.WorkVersion = current.Version
		approved, err := rt.DecideReviewed(e.ctx, e.tn, b.ID, vote)
		if err != nil || approved.State != action.StateReady || len(approved.ApprovalLog) != 1 || approved.ApprovalLog[0].ReviewDigest != vote.ReviewDigest {
			t.Fatalf("approval: %v %v", approved.State, err)
		}
		after, err := e.store.GetWork(e.ctx, e.tn, id)
		if err != nil || after.LastSeq != current.LastSeq+2 || after.WakeAt == nil {
			t.Fatal("missing durable wake", err)
		}
		if _, err := e.store.ApplyWork(e.ctx, work.Mutation{TenantID: e.tn, WorkID: id, ExpectedVersion: after.Version, ClearWake: true, ActorType: "system", ActorID: "test", Now: e.clock.now()}); err != nil {
			t.Fatal(err)
		}
	})
}
