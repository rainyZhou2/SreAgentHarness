package localstore

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
	gw "go-sre-harness/internal/gateway"
	contracts "go-sre-harness/internal/store"
)

func TestHistoryEvictsTerminalRunsWithoutLosingAccess(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "history.db")
	open := func() *Store {
		s, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open()
	req := domain.CreateRunRequest{TenantID: "t", GoalRef: "goal", InitiatorID: "owner", InitiatorType: "user"}
	var first string
	for n := 0; n < 84; n++ {
		req.IdempotencyKey = fmt.Sprint(n)
		r, created, err := s.CreateRun(ctx, req)
		if err != nil || !created {
			t.Fatal(n, err)
		}
		if n == 0 {
			first = r.ID
		}
		if err := s.FailRun(ctx, "t", r.ID, "history"); err != nil {
			t.Fatal(err)
		}
	}
	active, _, err := s.CreateRun(ctx, domain.CreateRunRequest{TenantID: "t", GoalRef: "active"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if i == 1 {
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
			s = open()
		}
		if len(s.runs) > terminalCacheSize+1 || len(s.steps) > 2*(terminalCacheSize+1) || len(s.runByKey) > terminalCacheSize {
			t.Fatalf("unbounded histories: runs %d, steps %d, keys %d", len(s.runs), len(s.steps), len(s.runByKey))
		}
		if r := s.RunnableRuns(); len(r) != 1 || r[0] != active.ID {
			t.Fatalf("active lost: %v", r)
		}
		got, err := s.ListRunsFor(ctx, "t", domain.RunFailed, 100, "owner")
		if err != nil || len(got) != 84 || got[83].ID != first {
			t.Fatal(len(got), err)
		}
		got, err = s.ListRunsFor(ctx, "t", domain.RunFailed, 100, "other")
		if err != nil || len(got) != 0 {
			t.Fatal(len(got), err)
		}
		req.IdempotencyKey = "0"
		if r, created, err := s.CreateRun(ctx, req); err != nil || created || r.ID != first {
			t.Fatal(r.ID, created, err)
		}
		if _, err = s.GetRun(ctx, "other", first); !errors.Is(err, domain.ErrNotFound) {
			t.Fatal(err)
		}
		steps, err := s.ListSteps(ctx, "t", first)
		if err != nil || len(steps) == 0 {
			t.Fatal(steps, err)
		}
		ev, err := s.ListEvents(ctx, "t", first, 0, 100)
		if err != nil || len(ev) == 0 {
			t.Fatal(err)
		}
	}
	defer s.Close()
	jobs, err := s.ClaimConsolidation(ctx, 100, time.Minute)
	if err != nil || len(jobs) != 84 {
		t.Fatal(len(jobs), err)
	}
}

func TestColdTurnRetryAndSessionTotals(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "turns.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	sess, _, err := s.CreateSession(ctx, domain.CreateSessionRequest{TenantID: "t", ActorID: "operator"})
	if err != nil {
		t.Fatal(err)
	}
	req := domain.SubmitTurnRequest{TenantID: "t", SessionID: sess.ID, ActorID: "operator", InputRef: "input"}
	var first domain.SubmittedTurn
	for i := 0; i < terminalCacheSize+3; i++ {
		req.ClientRequestID = fmt.Sprint(i)
		turn, err := s.SubmitTurn(ctx, req, domain.BranchQueue, 10)
		if err != nil || turn.Queued {
			t.Fatal(i, err, turn)
		}
		if i == 0 {
			first = turn
		}
		if err = s.FailRun(ctx, "t", turn.RunID, "failed"); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.turns) > terminalCacheSize {
		t.Fatalf("%d retained turns", len(s.turns))
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	req.ClientRequestID = "0"
	again, err := s.SubmitTurn(ctx, req, domain.BranchQueue, 10)
	if err != nil || again.TurnID != first.TurnID || again.Status != domain.TurnFailed {
		t.Fatal(again, err)
	}
	turns, err := s.ListTurns(ctx, "t", sess.ID, "")
	if err != nil || len(turns) != terminalCacheSize+3 {
		t.Fatal(len(turns), err)
	}
	list, err := s.ListSessions(ctx, "t", contracts.SessionFilter{})
	if err != nil || len(list) != 1 || list[0].Turns != int64(len(turns)) || list[0].ActiveTurns != 0 {
		t.Fatal(list, err)
	}
	if _, err = s.GetTurn(ctx, "other", first.TurnID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestHistoricalModelUsageAfterRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "cost.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	run, _, err := s.CreateRun(ctx, domain.CreateRunRequest{TenantID: "t", ProfileID: "p", GoalRef: "g"})
	if err != nil {
		t.Fatal(err)
	}
	scope := gw.Scope{TenantID: "t", RunID: run.ID}
	if err = s.CreateModelRequest(ctx, scope, gw.RequestRecord{ID: "request"}); err != nil {
		t.Fatal(err)
	}
	if err = s.StartModelAttempt(ctx, scope, gw.AttemptRecord{ID: "attempt", ModelRequestID: "request", ModelID: "model"}); err != nil {
		t.Fatal(err)
	}
	if err = s.FinishModelRequest(ctx, scope, gw.RequestResult{ID: "request", Status: "DONE"}); err != nil {
		t.Fatal(err)
	}
	if err = s.FailRun(ctx, "t", run.ID, "reason"); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.AppendUsage(ctx, "t", gw.UsageRecord{AttemptID: "attempt", CostMicros: 123}); err != nil {
		t.Fatal(err)
	}
	if err = s.AppendUsage(ctx, "other", gw.UsageRecord{AttemptID: "attempt", CostMicros: 9}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatal(err)
	}
	cost, err := s.RunCost(ctx, "t", run.ID)
	if err != nil || cost.CostMicros != 123 || cost.ByModel["model"] != 123 {
		t.Fatal(cost, err)
	}
	stats, err := s.RolloutStats(ctx, "t", "", true, "p", time.Time{})
	if err != nil || stats.Failed != 1 || stats.CostMicros != 123 {
		t.Fatal(stats, err)
	}
}
