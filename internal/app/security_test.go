package app

import (
	"strings"
	"testing"

	"go-sre-harness/internal/security"
)

func TestSecurityModeConfig(t *testing.T) {
	for input, want := range map[string]security.Mode{
		"": security.ModeEnforce, " ENFORCE ": security.ModeEnforce,
		"shadow": security.ModeShadow, "enforce": security.ModeEnforce,
	} {
		got, err := securityMode(func(string) string { return input })
		if err != nil || got != want {
			t.Fatalf("%q: got %q, %v; want %q", input, got, err, want)
		}
	}
	for _, invalid := range []string{"off", "legacy", "observe"} {
		if _, err := securityMode(func(string) string { return invalid }); err == nil {
			t.Fatal("invalid mode accepted", invalid)
		}
	}
}

func TestEnforceRequiresSecurityDependencies(t *testing.T) {
	err := (&security.Service{Mode: security.ModeEnforce}).Validate(false, false)
	if err == nil || !strings.Contains(err.Error(), "recorder") {
		t.Fatalf("missing recorder must fail startup: %v", err)
	}
}

func TestSecurityConfigPreservesRules(t *testing.T) {
	zero := 0
	base := File{Security: SecurityConfig{Constraints: []security.ConstraintRule{{Name: "base", Version: "v1"}}}}
	merged, err := merge(base, File{Security: SecurityConfig{Constraints: []security.ConstraintRule{{Name: "rollout", Version: "v2", CanaryPercent: &zero}}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(merged.Security.Constraints) != 1 || merged.Security.Constraints[0].Name != "rollout" {
		t.Fatalf("security constraints were not merged: %+v", merged.Security)
	}
	if _, err := security.CompileConstraints(merged.Security.Constraints); err != nil {
		t.Fatal(err)
	}
}
