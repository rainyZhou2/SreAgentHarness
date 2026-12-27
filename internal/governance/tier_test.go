package governance

import "testing"

func TestResolveTier(t *testing.T) {
	for _, tc := range []struct {
		tier, env, other string
		want             Tier
	}{
		{"", "", "", TierLocal}, {"", "prod", "", TierProduction}, {"staging", "staging", "STAGING", TierStaging}, {"production", "dev", "", ""}, {"local", "", "production", ""}, {"unknown", "", "", ""}, {"", "production", "bad", ""},
	} {
		env := map[string]string{"HARNESS_DEPLOYMENT_TIER": tc.tier, "HARNESS_ENV": tc.env, "HARNESS_ENVIRONMENT": tc.other}
		got, err := ResolveTier(func(k string) string { return env[k] })
		if got != tc.want || (err == nil) != (tc.want != "") {
			t.Errorf("resolve %+v = %q, %v", tc, got, err)
		}
	}
}
