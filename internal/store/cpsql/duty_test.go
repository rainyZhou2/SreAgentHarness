package cpsql

import (
	"errors"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/security/revocation"
	"go-sre-harness/internal/work"
)

func TestIncidentDutyCAS(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx := t.Context()
		tenantID := tenant()
		p := duty.Policy{Tenant: tenantID, Subject: "service://prod/checkout", AckSeconds: 5, UpdateSeconds: 30, HandoffSeconds: 10, EscalateTo: "pager", Levels: []duty.Level{{Name: "minor"}}, RelayURL: "https://relay.example/notify"}
		var err error
		s.IncidentPolicies, err = duty.Compile([]duty.Policy{p})
		if err != nil {
			t.Fatal(err)
		}
		n := newWork(tenantID, "duty")
		n.Now = t0
		w, _, err := s.CreateWork(ctx, n)
		if err != nil {
			t.Fatal(err)
		}
		due, err := s.DueDuties(ctx, t0.Add(6*time.Second), 50)
		if err != nil || len(due) == 0 {
			t.Fatalf("no ack due %v", err)
		}
		tick := work.Mutation{TenantID: w.TenantID, WorkID: w.ID, ActorType: "system", ActorID: "timer", ExpectedVersion: w.Version, Now: t0.Add(6 * time.Second)}
		w, state, err := s.ApplyDuty(ctx, tick, duty.Input{Command: duty.Command{Generation: 1, Operation: "tick"}, System: true})
		if err != nil || len(state.Escalations) != 1 || state.Escalations[0] != "ack" {
			t.Fatal(state, err)
		}
		if _, _, err = s.ApplyDuty(ctx, tick, duty.Input{Command: duty.Command{Generation: 1, Operation: "tick"}, System: true}); !errors.Is(err, work.ErrVersionConflict) {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		actors := []string{"alice", "bob"}
		results := make([]error, 2)
		cmd := duty.Input{Command: duty.Command{Generation: 1, Operation: "claim", Role: "commander"}}
		mut := func(actor string) work.Mutation {
			return work.Mutation{TenantID: w.TenantID, WorkID: w.ID, ActorType: "user", ActorID: actor, Now: t0.Add(7 * time.Second), ExpectedVersion: w.Version, Command: &work.CommandRecord{Type: "incident", Key: "claim-" + actor, RequestHash: actor}}
		}
		for i, actor := range actors {
			wg.Add(1)
			go func() { defer wg.Done(); _, _, results[i] = s.ApplyDuty(ctx, mut(actor), cmd) }()
		}
		wg.Wait()
		state, err = s.IncidentDuty(ctx, tenantID, w.ID)
		if err != nil {
			t.Fatal(err)
		}
		winner := state.Roles["commander"].Owner
		for i, actor := range actors {
			if actor == winner && results[i] != nil || actor != winner && !errors.Is(results[i], work.ErrVersionConflict) {
				t.Fatal(results, winner)
			}
		}
		if winner == "" || len(state.Escalations) != 0 {
			t.Fatal(state)
		}
		replay, _, err := s.ApplyDuty(ctx, mut(winner), cmd)
		if err != nil || replay.Version != w.Version+1 {
			t.Fatal(err, replay.Version)
		}
		if other, err := s.IncidentDuty(ctx, tenant(), w.ID); err != nil || other != nil {
			t.Fatal("tenant leak", err)
		}
		w = replay
		m := mut(winner)
		m.Command.Key = "offer"
		w, state, err = s.ApplyDuty(ctx, m, duty.Input{Command: duty.Command{Operation: "offer", Role: "commander", To: "next", Generation: 1}})
		if err != nil {
			t.Fatal(err)
		}
		for i, key := range []string{"accept-1", "accept-2"} {
			m := mut("next")
			m.Command.Key = key
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _, results[i] = s.ApplyDuty(ctx, m, duty.Input{Command: duty.Command{Operation: "accept", Role: "commander", Generation: 1, Ref: state.Roles["commander"].OfferID}})
			}()
		}
		wg.Wait()
		if !(results[0] == nil && errors.Is(results[1], work.ErrVersionConflict) || results[1] == nil && errors.Is(results[0], work.ErrVersionConflict)) {
			t.Fatal(results)
		}
		w, err = s.GetWork(ctx, tenantID, w.ID)
		if err != nil {
			t.Fatal(err)
		}
		winner = "next"
		m = mut(winner)
		m.Command.Key = "draft"
		w, state, err = s.ApplyDuty(ctx, m, duty.Input{Command: duty.Command{Operation: "draft", Generation: 1, Template: "investigating"}})
		if err != nil {
			t.Fatal(err)
		}
		m = mut("approver")
		m.Command.Key = "publish"
		w, state, err = s.ApplyDuty(ctx, m, duty.Input{Approver: true, Command: duty.Command{Operation: "publish", Generation: 1, Ref: state.Notice.ID}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.Revoke(ctx, revocation.Event{TenantID: tenantID, Scope: "subject", ScopeID: "approver", ActorID: "admin", IdempotencyKey: "revoke", Reason: "access removed"}); err != nil {
			t.Fatal(err)
		}
		tick.ExpectedVersion = w.Version
		tick.Now = t0.Add(8 * time.Second)
		w, state, err = s.ApplyDuty(ctx, tick, duty.Input{System: true, Command: duty.Command{Operation: "tick", Generation: 1}})
		if err != nil || state.Notice.Status != "revoked" {
			t.Fatal(state, err)
		}
		g := 2
		if _, err := s.ApplyWork(ctx, work.Mutation{TenantID: tenantID, WorkID: w.ID, ActorType: "system", ActorID: "timer", Now: t0.Add(time.Minute), ExpectedVersion: w.Version, Generation: &g}); err != nil {
			t.Fatal(err)
		}
		newer, err := s.IncidentDuty(ctx, tenantID, w.ID)
		if err != nil || newer.Generation != 2 || newer.Notice != nil || newer.Roles["commander"].Owner != winner {
			t.Fatal(newer, err)
		}
	})
}
