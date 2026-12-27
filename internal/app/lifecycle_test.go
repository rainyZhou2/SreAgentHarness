package app

import (
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/lifecyclehttp"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/workengine"
)

func TestLifecycleDelegationIsExplicit(t *testing.T) {
	grant := orchestration.LifecycleGrant{IncidentTemplate: "incident", IncidentVersion: 1, CorrectionTemplate: "correct", CorrectionVersion: 1, Action: "switch", ActionVersion: "1", Target: "route://prod/a", Field: "active", IncidentBefore: "a", IncidentAfter: "b", CorrectionAfter: "c"}
	vote := workengine.ReviewGrant{Tenant: "a", Template: "incident", TemplateVersion: 1, Stage: "release", Target: grant.Target, Action: "switch", ActionVersion: "1", Diff: action.FieldDiff{Field: "active", Before: "a", After: "b"}}
	cfg := LifecycleConfig{Tenant: "a", Actor: "verifier", Endpoint: lifecyclehttp.Endpoint{URL: "https://evidence", TokenFile: "/auth/key"}, Grants: []orchestration.LifecycleGrant{grant}, Review: &ReviewConfig{Actor: "reviewer", Alias: "critic", Grants: []workengine.ReviewGrant{vote}}}
	flags := workengine.Flags{Actions: true, RequireDistinctApprover: true, ActionAllowlist: []string{"switch"}, ActionScope: []string{grant.Target}}
	check := func(c LifecycleConfig, f workengine.Flags, ok bool) {
		t.Helper()
		if err := validateLifecycle([]LifecycleConfig{c}, f); (err == nil) != ok {
			t.Fatalf("valid=%v: %v", ok, err)
		}
	}
	check(cfg, flags, true)
	for _, change := range []func(*workengine.ReviewGrant){
		func(v *workengine.ReviewGrant) { v.Tenant = "b" },
		func(v *workengine.ReviewGrant) { v.Diff.Field = "password" },
		func(v *workengine.ReviewGrant) { v.Target = "route://prod/*" },
		func(v *workengine.ReviewGrant) { v.ActionVersion = "2" },
		func(v *workengine.ReviewGrant) { v.TemplateVersion = 2 },
		func(v *workengine.ReviewGrant) { v.Diff.Before = "other" },
	} {
		bad := vote
		change(&bad)
		cfg.Review.Grants[0] = bad
		check(cfg, flags, false)
	}
	cfg.Review.Grants[0] = vote
	cfg.Review.Actor = cfg.Actor
	check(cfg, flags, false)
	cfg.Review = nil
	check(cfg, flags, true)
	if validateLifecycle([]LifecycleConfig{cfg, cfg}, flags) == nil {
		t.Fatal("ambiguous ownership")
	}
	flags.Preauthorized = []string{"switch"}
	check(cfg, flags, false)
	flags.Preauthorized = nil
	flags.Actions = false
	check(cfg, flags, false)
}
