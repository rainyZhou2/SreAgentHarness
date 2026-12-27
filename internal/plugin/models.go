package plugin

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"go-sre-harness/internal/gateway"
)

func ModelSpecs(getenv func(string) string) (Specs, error) {
	var specs Specs
	if key := getenv("ANTHROPIC_API_KEY"); key != "" {
		specs = append(specs, NewSpec("anthropic", map[string]any{"api_key": key, "base_url": getenv("HARNESS_ANTHROPIC_BASE_URL"), "effort": getenv("HARNESS_ANTHROPIC_EFFORT")}))
	}
	if key := getenv("GEMINI_API_KEY"); key != "" {
		specs = append(specs, NewSpec("gemini", map[string]any{"api_key": key, "base_url": getenv("HARNESS_GEMINI_BASE_URL"), "model": getenv("HARNESS_GEMINI_MODEL")}))
	}
	url, model := strings.TrimSpace(getenv("HARNESS_OPENAI_BASE_URL")), strings.TrimSpace(getenv("HARNESS_OPENAI_MODEL"))
	if (url == "") != (model == "") {
		return nil, fmt.Errorf("HARNESS_OPENAI_BASE_URL and HARNESS_OPENAI_MODEL must be configured together")
	}
	if url != "" {
		var disable bool
		if raw := getenv("HARNESS_OPENAI_DISABLE_THINKING"); raw != "" {
			v, err := strconv.ParseBool(raw)
			if err != nil {
				return nil, fmt.Errorf("invalid HARNESS_OPENAI_DISABLE_THINKING: %w", err)
			}
			disable = v
		}
		specs = append(specs, NewSpec("openai", map[string]any{"base_url": url, "model": model, "api_key": getenv("HARNESS_OPENAI_API_KEY"), "disable_thinking": disable}))
	}
	return specs, nil
}

func ModelRoutes(ctx context.Context, h *Host, specs Specs) (gateway.RoutePolicy, []gateway.Provider, error) {
	backends, err := BuildAll(ctx, ModelProvider, h, specs)
	if err != nil {
		return gateway.RoutePolicy{}, nil, err
	}
	var parts []gateway.PolicyPart
	var providers []gateway.Provider
	ids := make(map[string]bool)
	for _, b := range backends {
		if b.Provider == nil || b.Provider.ID() == "" {
			return gateway.RoutePolicy{}, nil, fmt.Errorf("model provider without identity")
		}
		id := b.Provider.ID()
		if ids[id] {
			return gateway.RoutePolicy{}, nil, fmt.Errorf("duplicate model provider %q", id)
		}
		ids[id] = true
		for _, ep := range b.Endpoints {
			if ep.ProviderID != id || ep.ID == "" || ep.ModelID == "" {
				return gateway.RoutePolicy{}, nil, fmt.Errorf("invalid endpoint %q for provider %q", ep.ID, id)
			}
		}
		parts = append(parts, gateway.PolicyPart{Endpoints: b.Endpoints, Aliases: b.Aliases})
		providers = append(providers, b.Provider)
	}
	policy, err := gateway.ComposePolicy("default", parts...)
	return policy, providers, err
}
