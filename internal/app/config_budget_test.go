package app

import "testing"

func TestModelBudgetConfiguration(t *testing.T) {
	for _, key := range []string{"HARNESS_MODEL_DAILY_BUDGET_USD", "HARNESS_RUN_MAX_COST_USD"} {
		for _, value := range []string{"-1", "1e-10", "garbage", "NaN", "+Inf", "1e28"} {
			if _, err := FromEnv(func(k string) string {
				if k == key {
					return value
				}
				return ""
			}); err == nil {
				t.Errorf("accepted %s=%q", key, value)
			}
		}
	}
}
