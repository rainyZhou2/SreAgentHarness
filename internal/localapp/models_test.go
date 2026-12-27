package localapp

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/profile"
)

func TestModelsRouteOnlyConfiguredProviders(t *testing.T) {
	for _, tc := range []struct {
		name            string
		env             map[string]string
		provider, model string
	}{
		{"offline", nil, "", ""},
		{"gemini", map[string]string{"GEMINI_API_KEY": "test", "HARNESS_GEMINI_MODEL": "selected"}, "gemini", "selected"},
		{"openai", map[string]string{"HARNESS_OPENAI_BASE_URL": "http://localhost/v1", "HARNESS_OPENAI_MODEL": "selected"}, "openai", "selected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			specs, err := plugin.ModelSpecs(func(k string) string { return tc.env[k] })
			if err != nil {
				t.Fatal(err)
			}
			h := plugin.NewHost("local", slog.Default())
			defer h.Close(context.Background())
			p, providers, err := plugin.ModelRoutes(t.Context(), h, specs)
			if err != nil {
				t.Fatal(err)
			}
			gw := gateway.New(p, gateway.NewMemLedger(), gateway.NewMemArtifacts(), gateway.Admission{}, nil, providers...)
			for _, alias := range []string{"sre-reasoning", "sre-fast"} {
				ep, err := gw.Resolve(gateway.Request{ModelAlias: alias}, gateway.Scope{TenantID: tenant})
				if tc.provider == "" {
					if err == nil || len(p.Endpoints) != 0 {
						t.Fatalf("unexpected offline endpoint %+v", ep)
					}
					continue
				}
				if err != nil || ep.ProviderID != tc.provider || ep.ModelID != tc.model {
					t.Fatalf("%s route %+v: %v", alias, ep, err)
				}
			}
		})
	}
}
func TestSeedCurrentProfilePreservesActiveAndPinnedVersions(t *testing.T) {
	ctx := t.Context()
	s, err := localstore.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := seedProfiles(ctx, s); err != nil {
		t.Fatal(err)
	}
	list, err := s.ListProfiles(ctx, tenant)
	if err != nil || len(list) != 1 || list[0].Version != profile.DefaultVersion || !list[0].Default {
		t.Fatalf("unexpected seed %+v: %v", list, err)
	}
	custom := []byte(`{"strategy":"llm","tools":[]}`)
	for _, v := range []int64{7, 12} {
		if _, err = s.RegisterProfile(ctx, tenant, profile.DefaultID, v, custom); err != nil {
			t.Fatal(err)
		}
	}
	if err = s.SetActiveVersion(ctx, tenant, profile.DefaultID, 7); err != nil {
		t.Fatal(err)
	}
	if err = seedProfiles(ctx, s); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ActiveVersion(ctx, tenant, profile.DefaultID); err != nil || got != 7 {
		t.Fatalf("active version %d: %v", got, err)
	}
	if _, err = s.RegisterProfile(ctx, tenant, profile.DefaultID, 7, []byte(profile.DefaultSpec)); !errors.Is(err, domain.ErrVersionConflict) {
		t.Fatalf("conflicting registration: %v", err)
	}
	if raw, err := s.ProfileSpec(ctx, tenant, profile.DefaultID, 7); err != nil || string(raw) != string(custom) {
		t.Fatal("pinned profile changed")
	}
}
