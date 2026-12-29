package app

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/governance"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/profile"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/tools/toolconfig"
	"go-sre-harness/internal/trigger"
	"go-sre-harness/internal/workengine"
)

// File is the harness configuration file (HARNESS_CONFIG, YAML or JSON).
// Core settings (database, listener, lease timing) stay in environment
// variables; everything pluggable is selected here. ${VAR} references are
// expanded from the environment, so secrets need not live in the file.
type File struct {
	Lifecycle []LifecycleConfig `json:"lifecycle,omitempty"`
	Settings  plugin.Settings   `json:"settings"`
	Models    ModelSettings     `json:"models"`
	Strategy  StrategyConfig    `json:"strategy"`
	// Plugins maps a kind (see GET /api/admin/plugins) to its plugin specs.
	// A kind present here replaces the environment-derived default for that
	// kind; kinds left out keep their defaults.
	Plugins map[string]plugin.Specs `json:"plugins"`
	// Triggers turn inbound webhooks and schedules into Work events.
	Triggers []trigger.Config `json:"triggers,omitempty"`
	// ToolOverlays attach operator metadata (labels, lifecycle, time
	// arguments, offload size) to tools by name, whatever their source.
	ToolOverlays map[string]tools.Overlay `json:"tool_overlays,omitempty"`
	// Work configures the control plane (templates, correlation rules).
	Work     workengine.Config `json:"work,omitempty"`
	Security SecurityConfig    `json:"security,omitempty"`
}

type ModelSettings struct {
	DailyBudgetUSD       float64 `json:"daily_budget_usd,omitempty"`
	MaxInflightPerTenant int     `json:"max_inflight_per_tenant,omitempty"`
	// Circuit breaker per endpoint: open after this many consecutive
	// failures (default 3) for CircuitCooldown (default 30s).
	CircuitFailureThreshold int             `json:"circuit_failure_threshold,omitempty"`
	CircuitCooldown         plugin.Duration `json:"circuit_cooldown,omitempty"`
}

type StrategyConfig struct {
	// Default strategy for profiles that do not name one.
	Default string `json:"default,omitempty"`
	// Aliases maps alternative names to a strategy plugin instance.
	Aliases map[string]string `json:"aliases,omitempty"`
}

var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(:-([^}]*))?\}`)

// expand replaces ${VAR} and ${VAR:-default}; a bare $ is left alone. An
// unset name with lower-case letters and no default (${subject},
// ${title}) is a Work template placeholder, not an environment variable,
// and is kept for the template engine.
func expand(b []byte) []byte {
	return envRef.ReplaceAllFunc(b, func(m []byte) []byte {
		sub := envRef.FindSubmatch(m)
		if v, ok := os.LookupEnv(string(sub[1])); ok && v != "" {
			return []byte(v)
		}
		if sub[2] == nil && bytes.ContainsAny(sub[1], "abcdefghijklmnopqrstuvwxyz") {
			return m
		}
		return sub[3]
	})
}

// LoadFile reads a config file, merging it over the environment defaults.
func LoadFile(path string, base File) (File, error) {
	if path == "" {
		return base, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return base, err
	}
	js, err := toJSON(path, raw)
	if err != nil {
		return base, fmt.Errorf("%s: %w", path, err)
	}
	var f File
	dec := json.NewDecoder(bytes.NewReader(js))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return base, fmt.Errorf("%s: %w", path, err)
	}
	return merge(base, f)
}

// toJSON converts YAML to JSON (after ${VAR} expansion inside string values).
func toJSON(path string, raw []byte) ([]byte, error) {
	ext := strings.ToLower(filepath.Ext(path))
	trimmed := bytes.TrimSpace(raw)
	if ext == ".json" || (len(trimmed) > 0 && trimmed[0] == '{') {
		return expandJSONStrings(raw)
	}
	var v any
	if err := yaml.Unmarshal(raw, &v); err != nil {
		return nil, err
	}
	v, err := normalize(v)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return expandJSONStrings(b)
}

// expandJSONStrings expands env references inside JSON string values only,
// re-encoding each so values containing quotes cannot break the document.
func expandJSONStrings(b []byte) ([]byte, error) {
	var v any
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var walk func(any) any
	walk = func(x any) any {
		switch t := x.(type) {
		case string:
			return string(expand([]byte(t)))
		case map[string]any:
			for k, e := range t {
				t[k] = walk(e)
			}
		case []any:
			for i, e := range t {
				t[i] = walk(e)
			}
		}
		return x
	}
	return json.Marshal(walk(v))
}

func normalize(v any) (any, error) {
	switch t := v.(type) {
	case map[string]any:
		for k, e := range t {
			n, err := normalize(e)
			if err != nil {
				return nil, err
			}
			t[k] = n
		}
		return t, nil
	case map[any]any:
		m := map[string]any{}
		for k, e := range t {
			n, err := normalize(e)
			if err != nil {
				return nil, err
			}
			m[fmt.Sprint(k)] = n
		}
		return m, nil
	case []any:
		for i, e := range t {
			n, err := normalize(e)
			if err != nil {
				return nil, err
			}
			t[i] = n
		}
		return t, nil
	}
	return v, nil
}

func merge(base, f File) (File, error) {
	known := map[string]bool{}
	for _, k := range plugin.Kinds() {
		known[k.Name] = true
	}
	out := base
	if f.Lifecycle != nil {
		out.Lifecycle = f.Lifecycle
	}
	if out.Plugins == nil {
		out.Plugins = map[string]plugin.Specs{}
	} else {
		cp := map[string]plugin.Specs{}
		for k, v := range out.Plugins {
			cp[k] = v
		}
		out.Plugins = cp
	}
	var unknown []string
	for k, v := range f.Plugins {
		if !known[k] {
			unknown = append(unknown, k)
			continue
		}
		out.Plugins[k] = v
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return out, fmt.Errorf("unknown plugin kinds %v", unknown)
	}
	if f.Settings.ModelAlias != "" {
		out.Settings.ModelAlias = f.Settings.ModelAlias
	}
	if f.Settings.ModelEffort != "" {
		out.Settings.ModelEffort = f.Settings.ModelEffort
	}
	if f.Settings.DefaultTenant != "" {
		out.Settings.DefaultTenant = f.Settings.DefaultTenant
	}
	if f.Settings.DefaultProfile != "" {
		out.Settings.DefaultProfile = f.Settings.DefaultProfile
	}
	if f.Settings.DefaultProfileVersion != 0 {
		out.Settings.DefaultProfileVersion = f.Settings.DefaultProfileVersion
	}
	if f.Models.CircuitFailureThreshold != 0 {
		out.Models.CircuitFailureThreshold = f.Models.CircuitFailureThreshold
	}
	if f.Models.CircuitCooldown != 0 {
		out.Models.CircuitCooldown = f.Models.CircuitCooldown
	}
	if f.Models.DailyBudgetUSD != 0 {
		out.Models.DailyBudgetUSD = f.Models.DailyBudgetUSD
	}
	if f.Models.MaxInflightPerTenant != 0 {
		out.Models.MaxInflightPerTenant = f.Models.MaxInflightPerTenant
	}
	if f.Strategy.Default != "" {
		out.Strategy.Default = f.Strategy.Default
	}
	if f.Strategy.Aliases != nil {
		out.Strategy.Aliases = f.Strategy.Aliases
	}
	if f.Triggers != nil {
		out.Triggers = f.Triggers
	}
	if f.ToolOverlays != nil {
		out.ToolOverlays = f.ToolOverlays
	}
	if f.Work.IncidentPolicies != nil {
		out.Work.IncidentPolicies = f.Work.IncidentPolicies
	}
	if f.Work.Observability != nil {
		out.Work.Observability = f.Work.Observability
	}
	if f.Work.Scheduling != nil {
		out.Work.Scheduling = f.Work.Scheduling
	}
	if f.Work.Authority != nil {
		out.Work.Authority = f.Work.Authority
	}
	if f.Work.Templates != nil {
		out.Work.Templates = f.Work.Templates
	}
	if f.Work.EventGoals != nil {
		out.Work.EventGoals = f.Work.EventGoals
	}
	if f.Work.CorrelationRules != nil {
		out.Work.CorrelationRules = f.Work.CorrelationRules
	}
	if f.Work.Queues != nil {
		out.Work.Queues = f.Work.Queues
	}
	if f.Work.Pools != nil {
		out.Work.Pools = f.Work.Pools
	}
	if f.Work.EventInbox != nil {
		out.Work.EventInbox = f.Work.EventInbox
	}
	if f.Work.EventSources != nil {
		out.Work.EventSources = f.Work.EventSources
	}
	out.Work.RequireSourcePolicy = base.Work.RequireSourcePolicy || f.Work.RequireSourcePolicy
	if f.Security.Constraints != nil {
		out.Security.Constraints = f.Security.Constraints
	}
	return out, nil
}

// Env reads configuration from environment variables.
type Env func(string) string

func (e Env) str(k, def string) string {
	if v := e(k); v != "" {
		return v
	}
	return def
}

func (e Env) dur(k string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(e(k)); err == nil {
		return d
	}
	return def
}

func (e Env) int(k string, def int) int {
	if n, err := strconv.Atoi(e(k)); err == nil {
		return n
	}
	return def
}

func (e Env) int64(k string, def int64) int64 {
	if n, err := strconv.ParseInt(e(k), 10, 64); err == nil {
		return n
	}
	return def
}

func (e Env) float(k string, def float64) float64 {
	if f, err := strconv.ParseFloat(e(k), 64); err == nil {
		return f
	}
	return def
}

func (e Env) bool(k string, def bool) bool {
	if b, err := strconv.ParseBool(e(k)); err == nil {
		return b
	}
	return def
}

func one(name string, cfg any) plugin.Specs { return plugin.Specs{plugin.NewSpec(name, cfg)} }

// FromEnv resolves runtime settings without a configuration file.
func FromEnv(e Env) (File, error) {
	return loadConfig(e, "")
}

func loadConfig(e Env, path string) (File, error) {
	if err := workengine.ValidateEventMode(e); err != nil {
		return File{}, err
	}
	base, err := envDefaults(e)
	if err != nil {
		return File{}, err
	}
	cfg, err := LoadFile(path, base)
	if err != nil {
		return File{}, err
	}
	if !gateway.ValidBudgetUSD(cfg.Models.DailyBudgetUSD) {
		return File{}, fmt.Errorf("invalid models.daily_budget_usd")
	}
	if err := validateLifecycle(cfg.Lifecycle, workengine.FlagsFromEnv(e)); err != nil {
		return File{}, err
	}
	if backend := e("HARNESS_ARTIFACT_BACKEND"); backend != "" {
		stores := cfg.Plugins["artifact_store"].Enabled()
		if (backend != "s3" && backend != "fs") || len(stores) != 1 || stores[0].Name != backend {
			return File{}, fmt.Errorf("HARNESS_ARTIFACT_BACKEND must match the enabled artifact store")
		}
	}
	// A file replaces the entire authenticator chain, including the dev default.
	tier, err := governance.ResolveTier(e)
	if err != nil {
		return File{}, err
	}
	if tier == governance.TierProduction {
		for _, spec := range cfg.Plugins["authenticator"].Enabled() {
			if spec.Name == "dev" {
				return File{}, fmt.Errorf("dev auth mode is forbidden in production")
			}
		}
	}
	return cfg, nil
}

func envDefaults(e Env) (File, error) {
	if _, err := securityMode(e); err != nil {
		return File{}, err
	}
	f := File{Plugins: map[string]plugin.Specs{}}
	f.Settings = plugin.Settings{ModelAlias: e.str("HARNESS_MODEL_ALIAS", "sre-reasoning"), ModelEffort: e("HARNESS_MODEL_EFFORT"),
		DefaultTenant: e.str("HARNESS_DEFAULT_TENANT", "tenant-a"), DefaultProfile: profile.DefaultID, DefaultProfileVersion: profile.DefaultVersion}
	budget, err := gateway.ParseBudgetUSD(e("HARNESS_MODEL_DAILY_BUDGET_USD"))
	if err != nil {
		return File{}, fmt.Errorf("HARNESS_MODEL_DAILY_BUDGET_USD: %w", err)
	}
	if _, err = gateway.ParseBudgetUSD(e("HARNESS_RUN_MAX_COST_USD")); err != nil {
		return File{}, fmt.Errorf("HARNESS_RUN_MAX_COST_USD: %w", err)
	}
	f.Models = ModelSettings{DailyBudgetUSD: budget, MaxInflightPerTenant: e.int("HARNESS_MODEL_MAX_INFLIGHT_PER_TENANT", 32)}
	if v := e.str("HARNESS_STRATEGY", "llm"); v != "llm" {
		return File{}, fmt.Errorf("unsupported HARNESS_STRATEGY %q: configure strategy plugins in HARNESS_CONFIG", v)
	}
	f.Strategy = StrategyConfig{Default: "llm"}
	p := f.Plugins
	p["telemetry"] = one("otlp", nil)
	p["artifact_store"] = one("fs", map[string]any{"root": e.str("HARNESS_ARTIFACT_DIR", "./data/artifacts")})
	p["policy"] = one("default", nil)
	if url := e("HARNESS_NATS_URL"); url != "" {
		broker := map[string]any{"url": url}
		events := map[string]any{"url": url,
			"stream":    e.str("HARNESS_EVENT_STREAM", "HARNESS_EVENTS"),
			"max_age":   e.dur("HARNESS_EVENT_STREAM_MAX_AGE", time.Hour).String(),
			"max_bytes": e.int64("HARNESS_EVENT_STREAM_MAX_BYTES", 2<<30)}
		if raw := strings.TrimSpace(e("HARNESS_JETSTREAM_REPLICAS")); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > 5 {
				return File{}, fmt.Errorf("HARNESS_JETSTREAM_REPLICAS must be between 1 and 5")
			}
			broker["replicas"], events["replicas"] = n, n
		}
		p["broker"] = one("nats", broker)
		p["stream_bus"] = one("nats", map[string]any{"url": url})
		p["event_bus"] = one("nats", events)
	} else {
		p["broker"] = one("local", nil)
		p["stream_bus"] = one("local", nil)
		p["event_bus"] = one("local", nil)
	}

	models, err := plugin.ModelSpecs(e)
	if err != nil {
		return File{}, err
	}
	p["model_provider"] = models
	p["profile_source"] = one("builtin", nil)
	p["route_policy"] = one("priority", nil)
	p["context_assembler"] = one("sectioned", nil)
	p["compactor"] = one("deterministic", nil)
	if url := e("HARNESS_EVENT_WEBHOOK_URL"); url != "" {
		cfg := map[string]any{"url": url, "format": e.str("HARNESS_EVENT_WEBHOOK_FORMAT", "json"),
			"secret": e("HARNESS_EVENT_WEBHOOK_SECRET")}
		if t := e("HARNESS_EVENT_TYPES"); t != "" {
			var types []string
			for _, x := range strings.Split(t, ",") {
				if x = strings.TrimSpace(x); x != "" {
					types = append(types, x)
				}
			}
			cfg["types"] = types
		}
		p["event_sink"] = one("webhook", cfg)
	}

	p["embedder"] = one("hashing", nil)
	p["memory_retriever"] = one("hybrid", map[string]any{"top_k": e.int("HARNESS_MEMORY_TOP_K", 5)})
	p["strategy"] = one("llm", nil)
	p["grader"] = one("grounded", nil)
	p["job"] = plugin.Specs{
		plugin.NewSpec("consolidator", map[string]any{"interval": e.dur("HARNESS_CONSOLIDATE_INTERVAL", 10*time.Second).String()}),
		plugin.NewSpec("rollout_monitor", map[string]any{"interval": e.dur("HARNESS_ROLLOUT_MONITOR_INTERVAL", time.Minute).String()}),
		plugin.NewSpec("event_relay", map[string]any{
			"interval":   e.dur("HARNESS_RELAY_INTERVAL", 250*time.Millisecond).String(),
			"batch":      e.int("HARNESS_RELAY_BATCH", 1000),
			"lease_ttl":  e.dur("HARNESS_RELAY_LEASE_TTL", 15*time.Second).String(),
			"start_from": "latest"}),
		plugin.NewSpec("retention", map[string]any{
			"interval":         e.dur("HARNESS_RETENTION_INTERVAL", 5*time.Minute).String(),
			"outbox_retention": e.dur("HARNESS_OUTBOX_RETENTION", 24*time.Hour).String(),
			"audit_retention":  e.dur("HARNESS_AUDIT_RETENTION", 0).String()}),
	}
	p["api"] = plugin.Specs{{Name: "memory"}, {Name: "eval"}, {Name: "extensions"}}

	var authn plugin.Specs
	for _, m := range strings.Split(e.str("HARNESS_AUTH_MODE", "dev"), ",") {
		switch strings.TrimSpace(m) {
		case "token":
			authn = append(authn, plugin.NewSpec("token", map[string]any{"tokens_file": e("HARNESS_AUTH_TOKENS_FILE")}))
		case "oidc":
			authn = append(authn, plugin.NewSpec("oidc", map[string]any{"issuer": e("HARNESS_OIDC_ISSUER"),
				"audience": e("HARNESS_OIDC_AUDIENCE"), "jwks_url": e("HARNESS_OIDC_JWKS_URL"),
				"tenant_claim": e("HARNESS_OIDC_TENANT_CLAIM"), "roles_claim": e("HARNESS_OIDC_ROLES_CLAIM")}))
		case "dev":
			authn = append(authn, plugin.NewSpec("dev", map[string]any{"allow_non_loopback": e.bool("HARNESS_ALLOW_DEV_AUTH", false)}))
		case "":
		default:
			return f, fmt.Errorf("unknown HARNESS_AUTH_MODE %q", m)
		}
	}
	p["authenticator"] = authn

	tools, err := toolSpecs(e("HARNESS_TOOLS_CONFIG"))
	if err != nil {
		return f, err
	}
	p["tools"] = tools
	return f, nil
}

// toolSpecs converts the legacy HARNESS_TOOLS_CONFIG file into tool plugin specs.
func toolSpecs(path string) (plugin.Specs, error) {
	c, err := toolconfig.Load(path)
	if err != nil {
		return nil, err
	}
	var out plugin.Specs
	out = append(out, plugin.Spec{Name: "web"})
	if c.Prometheus != nil {
		out = append(out, plugin.NewSpec("prometheus", c.Prometheus))
	}
	if c.Kubernetes != nil {
		out = append(out, plugin.NewSpec("kubernetes", c.Kubernetes))
	}
	for _, s := range c.MCPServers {
		sp := plugin.NewSpec("mcp", s)
		sp.Instance = "mcp:" + s.Name
		out = append(out, sp)
	}
	for _, r := range c.Remote {
		sp := plugin.NewSpec("remote", r)
		sp.Instance = "remote:" + r.Name
		out = append(out, sp)
	}
	return out, nil
}
