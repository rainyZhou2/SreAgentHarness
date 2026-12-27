package governance

import (
	"fmt"
	"strings"
)

func ResolveTier(getenv func(string) string) (Tier, error) {
	var selected Tier
	var source string
	for _, name := range []string{"HARNESS_DEPLOYMENT_TIER", "HARNESS_ENVIRONMENT", "HARNESS_ENV"} {
		raw := strings.ToLower(strings.TrimSpace(getenv(name)))
		if raw == "" {
			continue
		}
		if name != "HARNESS_DEPLOYMENT_TIER" {
			switch raw {
			case "prod":
				raw = string(TierProduction)
			case "dev", "development":
				raw = string(TierLocal)
			}
		}
		tier, err := ParseTier(raw)
		if err != nil {
			return "", fmt.Errorf("%s: %w", name, err)
		}
		if source != "" && tier != selected {
			return "", fmt.Errorf("conflicting deployment tiers in %s and %s: set only HARNESS_DEPLOYMENT_TIER", source, name)
		}
		selected, source = tier, name
	}
	if selected == "" {
		return TierLocal, nil
	}
	return selected, nil
}
