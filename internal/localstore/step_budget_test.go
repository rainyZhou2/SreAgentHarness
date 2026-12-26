package localstore

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
)

func TestPinnedLocalStepBudget(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name  string
		start int64
		limit int
		want  domain.RunStatus
	}{
		{"at limit", 0, 3, domain.RunCompleted},
		{"no partial plan", 0, 2, domain.RunFailed},
		{"fork keeps prior sequence", 1, 3, domain.RunFailed},
		{"unset", 0, 0, domain.RunCompleted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "k.db")
			s, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if s != nil {
					s.Close()
				}
			}()
			spec, err := json.Marshal(map[string]int{"max_steps": tc.limit})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.RegisterProfile(ctx, "t", "p", 1, spec); err != nil {
				t.Fatal(err)
			}
			if _, err = s.RegisterProfile(ctx, "t", "p", 2, json.RawMessage(`{"max_steps":9}`)); err != nil {
				t.Fatal(err)
			}
			reason := domain.PlannedStep{Kind: domain.StepReason, Executor: "reasoner", InputRef: "g", InputHash: "hash"}
			r, _, err := s.CreateRun(ctx, domain.CreateRunRequest{TenantID: "t", ProfileID: "p", ProfileVersion: 1, StepSeqStart: tc.start, InitialSteps: []domain.PlannedStep{reason}})
			if err != nil {
				t.Fatal(err)
			}
			commit := func(res domain.StepSuccess) {
				t.Helper()
				l, err := s.ClaimStep(ctx, r.ID, "w", time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				if err = s.CommitSuccess(ctx, l, res); err != nil {
					t.Fatal(err)
				}
			}
			commit(domain.StepSuccess{Plan: []domain.PlannedStep{{Kind: domain.StepTool, Executor: "read", Intent: &domain.ActionIntent{ToolName: "read", RiskClass: "R0"}}, reason}})
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = Open(path)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == domain.RunCompleted {
				commit(domain.StepSuccess{})
				commit(domain.StepSuccess{Complete: true, ResultRef: "result"})
			}
			got, err := s.GetRun(ctx, "t", r.ID)
			if err != nil || got.Status != tc.want || got.LeaseOwner != nil {
				t.Fatalf("status=%s lease=%v err=%v", got.Status, got.LeaseOwner, err)
			}
			if tc.want == domain.RunFailed {
				steps, err := s.ListSteps(ctx, "t", r.ID)
				if err != nil || len(steps) != 1 || steps[0].Status != domain.StepSucceeded || got.FailureReason == nil || *got.FailureReason != "step budget exhausted" {
					t.Fatalf("steps=%v reason=%v err=%v", steps, got.FailureReason, err)
				}
				if _, err = s.ClaimStep(ctx, r.ID, "w", time.Minute); !errors.Is(err, domain.ErrNoRunnableStep) {
					t.Fatalf("claim after budget exhaustion: %v", err)
				}
			}
		})
	}
}

func TestLocalClaimEnforcesStepBudget(t *testing.T) {
	for _, tc := range []struct{ spec, reason string }{
		{`{"max_steps":1}`, "step budget exhausted"},
		{`{"max_steps":"broken"}`, "invalid profile step budget"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			ctx := t.Context()
			s, err := Open(filepath.Join(t.TempDir(), "k.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if _, err = s.RegisterProfile(ctx, "t", "p", 1, json.RawMessage(tc.spec)); err != nil {
				t.Fatal(err)
			}
			r, _, err := s.CreateRun(ctx, domain.CreateRunRequest{TenantID: "t", ProfileID: "p", ProfileVersion: 1})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.ClaimStep(ctx, r.ID, "w", time.Minute); !errors.Is(err, domain.ErrNoRunnableStep) {
				t.Fatalf("claim: %v", err)
			}
			got, err := s.GetRun(ctx, "t", r.ID)
			if err != nil || got.Status != domain.RunFailed || got.FailureReason == nil || *got.FailureReason != tc.reason {
				t.Fatalf("status=%s reason=%v err=%v", got.Status, got.FailureReason, err)
			}
		})
	}
}
