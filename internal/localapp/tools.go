package localapp

import (
	"log/slog"
	"os"
	"strings"

	"go-sre-harness/internal/kernel"
	"go-sre-harness/internal/netguard"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/tools/sretools"
	"go-sre-harness/internal/tools/web"
)

func registerLocalTools(reg *tools.Registry, getenv func(string) string, log *slog.Logger) {
	if !strings.EqualFold(getenv("HARNESS_LOCAL_WEB"), "off") {
		reg.Register(web.NewFetchTool(web.FetchConfig{Policy: netguard.NetPolicy{}}))
	}
	if url := getenv("HARNESS_LOCAL_PROMETHEUS_URL"); url != "" {
		p, err := sretools.NewPrometheus(sretools.PrometheusConfig{URL: url})
		if err != nil {
			log.Warn("prometheus tools disabled", "err", err)
			return
		}
		for _, t := range p.Tools() {
			reg.Register(t)
		}
	}
}

func localCompactor(g kernel.Generator, log *slog.Logger, enabled bool) kernel.Compactor {
	if strings.EqualFold(os.Getenv("HARNESS_LOCAL_LLM_COMPACT"), "off") || !enabled {
		return nil // the worker default (deterministic)
	}
	return &kernel.LLMCompactor{Gateway: g, Alias: "sre-reasoning", Log: log.With("component", "compactor")}
}
