package app

import (
	"testing"

	"go-sre-harness/internal/plugin"
)

func TestRuntimeHasNoSyntheticProviderOrTools(t *testing.T) {
	cfg, err := FromEnv(func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Plugins["model_provider"].Enabled()) != 0 || cfg.Strategy.Default != "llm" || len(cfg.Strategy.Aliases) != 0 {
		t.Fatal("unexpected implicit model or strategy")
	}
	for _, kind := range []string{"tools", "strategy"} {
		for _, s := range cfg.Plugins[kind].Enabled() {
			if s.Name == "demo" || s.Name == "rule_based" {
				t.Fatalf("synthetic plugin %s", s.Name)
			}
		}
	}
	for kind, name := range map[string]string{"model_provider": "scripted", "tools": "demo", "strategy": "rule_based"} {
		if plugin.ValidateSpecs(map[string]plugin.Specs{kind: {{Name: name}}}, Version) == nil {
			t.Fatalf("retired %s can still be configured", name)
		}
	}
	if _, err = FromEnv(func(k string) string {
		if k == "HARNESS_STRATEGY" {
			return "rule"
		}
		return ""
	}); err == nil {
		t.Fatal("retired strategy silently accepted")
	}
}
