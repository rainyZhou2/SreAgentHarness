package app

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFromEnvRejectsDevAuthInProduction(t *testing.T) {
	env := func(m map[string]string) Env {
		return func(k string) string { return m[k] }
	}
	if _, err := FromEnv(env(map[string]string{"HARNESS_ENV": "production"})); err == nil || !strings.Contains(err.Error(), "dev auth mode is forbidden") {
		t.Fatalf("expected error in production with default dev auth, got %v", err)
	}
	if _, err := FromEnv(env(map[string]string{
		"HARNESS_ENV":       "production",
		"HARNESS_AUTH_MODE": "token",
	})); err != nil {
		t.Fatalf("token auth in production should succeed, got %v", err)
	}
	if _, err := FromEnv(env(map[string]string{
		"HARNESS_ENV":            "production",
		"HARNESS_ALLOW_DEV_AUTH": "true",
	})); err != nil {
		t.Fatalf("explicit override should succeed, got %v", err)
	}
}

func TestProductionAuthUsesEffectiveChain(t *testing.T) {
	for _, key := range []string{"HARNESS_DEPLOYMENT_TIER", "HARNESS_ENVIRONMENT"} {
		if _, err := FromEnv(func(k string) string {
			if k == key {
				return "production"
			}
			return ""
		}); err == nil {
			t.Errorf("dev allowed for %s", key)
		}
	}
	for _, tc := range []struct {
		name, mode, chain string
		reject            bool
	}{
		{"token replaces default", "", `{"name":"token"}`, false},
		{"mixed chain overrides token", "token", `{"name":"token"},{"name":"dev"}`, true},
		{"disabled dev", "", `{"name":"dev","enabled":false},{"name":"token"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(`{"plugins":{"authenticator":[`+tc.chain+`]}}`), 0600); err != nil {
				t.Fatal(err)
			}
			env := map[string]string{"HARNESS_ENV": "prod", "HARNESS_AUTH_MODE": tc.mode, "HARNESS_WORK_ENGINE_ENABLED": "false"}
			_, err := loadConfig(func(k string) string { return env[k] }, path)
			if (err != nil) != tc.reject || err != nil && !strings.Contains(err.Error(), "dev auth mode is forbidden") {
				t.Fatalf("unexpected auth validation: %v", err)
			}
		})
	}
}
