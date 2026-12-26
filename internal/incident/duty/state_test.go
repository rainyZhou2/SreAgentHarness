package duty

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func policy() Policy {
	return Policy{Tenant: "t", Subject: "service://prod/search", EscalateTo: "oncall", AckSeconds: 30, UpdateSeconds: 60, HandoffSeconds: 20, Levels: []Level{{"minor", 0}, {"major", 500}}, RelayURL: "https://relay.example/status"}
}

func TestDuty(t *testing.T) {
	now := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	p := policy()
	policies, err := Compile([]Policy{p})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := policies.Match("t", []string{p.Subject, "other"}); ok {
		t.Fatal("ambiguous policy")
	}
	s := Start(1, now, Signal{}, p)
	apply := func(actor string, c Command, want error) {
		t.Helper()
		c.Generation = 1
		_, err := s.Apply(p, Input{Actor: actor, Command: c, Now: now})
		if !errors.Is(err, want) {
			t.Fatalf("%s: %v want %v", c.Operation, err, want)
		}
	}
	apply("alice", Command{Operation: "claim", Role: "commander"}, nil)
	apply("bob", Command{Operation: "claim", Role: "commander"}, ErrConflict)
	apply("bob", Command{Operation: "offer", Role: "commander", To: "alice"}, ErrDenied)
	apply("alice", Command{Operation: "offer", Role: "commander", To: "bob"}, nil)
	if s.Roles["commander"].Owner != "alice" {
		t.Fatal("transfer before acknowledgement")
	}
	id := s.Roles["commander"].OfferID
	apply("mallory", Command{Operation: "accept", Role: "commander", Ref: id}, ErrDenied)
	apply("bob", Command{Operation: "accept", Role: "commander", Ref: "stale"}, ErrConflict)
	apply("bob", Command{Operation: "accept", Role: "commander", Ref: id}, nil)
	apply("alice", Command{Operation: "measure", Impact: &Impact{Total: 100, Affected: 5}}, ErrDenied)
	symptom := now.Add(-time.Minute)
	apply("bob", Command{Operation: "measure", Impact: &Impact{Total: 100, Affected: 5, FirstSymptomAt: &symptom}}, nil)
	if s.Severity != "major" || s.Roles["commander"].Owner != "bob" {
		t.Fatal(s)
	}
	apply("bob", Command{Operation: "measure", Impact: &Impact{Total: 0}}, ErrInvalid)
	apply("bob", Command{Operation: "measure", Impact: &Impact{Total: 1, Affected: 2}}, ErrInvalid)
	apply("bob", Command{Operation: "offer", Role: "commander", To: "carol"}, nil)
	now = now.Add(20 * time.Second)
	apply("carol", Command{Operation: "accept", Role: "commander", Ref: s.Roles["commander"].OfferID}, ErrConflict)
	events, err := s.Apply(p, Input{System: true, Now: now, Command: Command{Operation: "tick", Generation: 1}})
	if err != nil || len(events) != 1 || s.Roles["commander"].Owner != "bob" || s.Roles["commander"].To != "" {
		t.Fatal(s, events, err)
	}
	if _, err = s.Apply(p, Input{Actor: "bob", Command: Command{Operation: "claim", Role: "operations", Generation: 2}, Now: now}); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}

func TestDutyPublication(t *testing.T) {
	p := policy()
	now := time.Now().UTC()
	s := Start(1, now, Signal{}, p)
	in := Input{Actor: "alice", Now: now}
	step := func(op string, want error) {
		t.Helper()
		in.Operation = op
		in.Generation = 1
		_, err := s.Apply(p, in)
		if !errors.Is(err, want) {
			t.Fatalf("%s: %v", op, err)
		}
	}
	in.Role = "communications"
	step("claim", nil)
	in.Role = ""
	in.Template = "token=secret"
	step("draft", ErrInvalid)
	in.Template = "investigating"
	step("draft", nil)
	if strings.Contains(s.Notice.Body, "secret") || strings.Contains(s.Notice.Body, "alice") {
		t.Fatal("unredacted")
	}
	in.Template = ""
	in.Ref = s.Notice.ID
	in.Approver = true
	step("publish", ErrDenied)
	in.Actor = "bob"
	in.Approver = false
	step("publish", ErrDenied)
	in.Approver = true
	step("publish", nil)
	step("tick", ErrDenied)
	in.System = true
	step("tick", nil)
	if s.Notice.Status != "sending" || s.Notice.Attempts != 1 {
		t.Fatal(s)
	}
	in.Attempt = 1
	in.Result = "retry"
	step("finish", nil)
	in.Now = *s.Notice.NextAt
	in.Revoked = true
	step("tick", nil)
	// Revocation stops retries without claiming the earlier timeout was a rejection.
	if s.Notice.Status != "unknown" || s.Notice.NextAt != nil {
		t.Fatal(s)
	}
}

func TestInvalidPolicy(t *testing.T) {
	for _, modify := range []func(*Policy){
		func(p *Policy) { p.AckSeconds = 0 }, func(p *Policy) { p.HandoffSeconds = -1 }, func(p *Policy) { p.Levels[1].MinBPS = 0 },
		func(p *Policy) { p.Subject = "invalid" }, func(p *Policy) { p.Levels = nil }, func(p *Policy) { p.Levels[0].MinBPS = 5 },
	} {
		p := policy()
		modify(&p)
		if _, err := Compile([]Policy{p}); err == nil {
			t.Fatal(p)
		}
	}
	if _, err := Compile([]Policy{policy(), policy()}); err == nil {
		t.Fatal("duplicate")
	}
}

func TestNoticeExhaustionRequiresReconciliation(t *testing.T) {
	now := time.Now().UTC()
	p := policy()
	s := Start(1, now, Signal{}, p)
	s.Notice = &Notice{ID: "n", Author: "author", Approver: "approver", Status: "queued", NextAt: &now}
	for i := 1; i <= MaxAttempts; i++ {
		at := *s.Notice.NextAt
		if _, err := s.Apply(p, Input{System: true, Now: at, Command: Command{Operation: "tick", Generation: 1}}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Apply(p, Input{System: true, Now: at, Command: Command{Operation: "finish", Ref: "n", Generation: 1}, Attempt: i, Result: "retry"}); err != nil {
			t.Fatal(err)
		}
	}
	if s.Notice.Status != "unknown" || s.Notice.NextAt != nil {
		t.Fatal(s.Notice)
	}
	cmd := Input{Actor: "reviewer", Now: now.Add(time.Minute), Command: Command{Operation: "resolve_notice", Generation: 1, Ref: "n", Resolution: "delivered"}}
	if _, err := s.Apply(p, cmd); !errors.Is(err, ErrDenied) {
		t.Fatal(err)
	}
	cmd.Approver = true
	if _, err := s.Apply(p, cmd); err != nil || s.Notice.Status != "delivered" || s.Notice.NextAt != nil {
		t.Fatal(err, s.Notice)
	}
	if _, err := s.Apply(p, cmd); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}

func TestDutyUpdateBoundAndEscalation(t *testing.T) {
	now := time.Now().UTC()
	p := policy()
	s := Start(1, now, Signal{}, p)
	in := Input{Actor: "alice", Now: now, Command: Command{Operation: "claim", Generation: 1, Role: "communications"}}
	if _, err := s.Apply(p, in); err != nil {
		t.Fatal(err)
	}
	in.Command = Command{Operation: "update", Generation: 1, NextUpdate: after(now, p.UpdateSeconds+1)}
	if _, err := s.Apply(p, in); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	in.NextUpdate = after(now, 2)
	if _, err := s.Apply(p, in); err != nil {
		t.Fatal(err)
	}
	tick := Input{System: true, Now: *in.NextUpdate, Command: Command{Operation: "tick", Generation: 1}}
	events, err := s.Apply(p, tick)
	if err != nil || len(events) != 1 || events[0].Role != "update" || events[0].To != p.EscalateTo || s.NextUpdate != nil {
		t.Fatal(events, s, err)
	}
	if _, err := s.Apply(p, tick); !errors.Is(err, ErrConflict) {
		t.Fatal("duplicate escalation", err)
	}
	in.Now = tick.Now
	in.NextUpdate = after(in.Now, p.UpdateSeconds)
	if _, err := s.Apply(p, in); err != nil || len(s.Escalations) != 0 {
		t.Fatal(s, err)
	}
}

func TestDutyReceiptSurvivesRestartAndClosure(t *testing.T) {
	now := time.Now().UTC()
	p := policy()
	for _, status := range []string{"unknown", "queued", "sending"} {
		s := Start(1, now, Signal{}, p)
		s.Notice = &Notice{ID: "notice", Author: "alice", Approver: "bob", Attempts: 1, NextAt: &now, Claim: "old", Status: status}
		for _, reopen := range []bool{true, false} {
			n := Restart(&s, 2, now, p, reopen).Notice
			if n == nil || n.Status != "unknown" || n.ID != "notice" || n.NextAt != nil || n.Claim != "" || s.Notice.Status != status {
				t.Errorf("restart %s: %+v", status, n)
			}
		}
	}
	s := Start(1, now, Signal{}, p)
	s.Notice = &Notice{ID: "n", Author: "author", Status: "sending", Attempts: 2, NextAt: &now, Claim: "one"}
	s.Close()
	in := Input{System: true, Now: now, Result: "delivered", Attempt: 1, Command: Command{Operation: "finish", Ref: "n", Generation: 1}}
	if _, err := s.Apply(p, in); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	in.Attempt = 2
	if _, err := s.Apply(p, in); err != nil || s.Notice.Status != "delivered" || s.Next() != nil {
		t.Fatal(s.Notice, err)
	}
	if _, err := s.Apply(p, in); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}
