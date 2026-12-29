// Package governance registers the built-in policy, grader and governance
// job plugins (rollout monitor, retention).
package governance

import (
	"context"
	"errors"
	"time"

	"go-sre-harness/internal/eval"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/reasoning/improve"
	"go-sre-harness/internal/retention"
)

type PolicyConfig struct {
	Version                string          `json:"version,omitempty"`
	Environment            string          `json:"environment,omitempty"`
	ApprovalTTL            plugin.Duration `json:"approval_ttl,omitempty"`
	AllowR1WithoutApproval bool            `json:"allow_r1_without_approval,omitempty"`
}

type IntervalConfig struct {
	Interval plugin.Duration `json:"interval,omitempty"`
}

type ImproverConfig struct {
	improve.Config
	Interval plugin.Duration `json:"interval,omitempty"`
	Window   plugin.Duration `json:"window,omitempty"`
	// InducerModelAlias enables playbook induction from failure cases with
	// this model alias (empty: template guidance only).
	InducerModelAlias string `json:"inducer_model_alias,omitempty"`
}

type RetentionConfig struct {
	Interval        plugin.Duration `json:"interval,omitempty"`
	OutboxRetention plugin.Duration `json:"outbox_retention,omitempty"`
	AuditRetention  plugin.Duration `json:"audit_retention,omitempty"` // 0 = keep forever
	// ReasoningRetention bounds reasoning_scores (default 2160h = 90 days).
	ReasoningRetention plugin.Duration `json:"reasoning_retention,omitempty"`
	Batch              int             `json:"batch,omitempty"`
}

func init() {
	plugin.Register(plugin.Policy, plugin.StaticDefinition("default", "v1.0.0", "risk-class policy: R0 allow, R1 allow outside production, R2 approval, R3 deny",
		plugin.StrictConfig[PolicyConfig](),
		func(_ context.Context, _ *plugin.Host, c plugin.Config) (policy.Gate, error) {
			d := policy.Default()
			cfg := PolicyConfig{Version: d.Version, Environment: d.Environment, ApprovalTTL: plugin.Duration(d.ApprovalTTL)}
			if err := c.Decode(&cfg); err != nil {
				return nil, err
			}
			return policy.Engine{Version: cfg.Version, Environment: cfg.Environment, ApprovalTTL: cfg.ApprovalTTL.D(),
				AllowR1WithoutApproval: cfg.AllowR1WithoutApproval}, nil
		}))
	plugin.Register(plugin.Policy, plugin.StaticDefinition("rules", "v1.0.0", "rule-based policy: matchers over tool, source, labels, target, environment, time window, rate and blast radius; the most restrictive matching rule decides, the framework floor always applies",
		plugin.StrictConfig[policy.RuleConfig](),
		func(_ context.Context, h *plugin.Host, c plugin.Config) (policy.Gate, error) {
			var cfg policy.RuleConfig
			if err := c.Decode(&cfg); err != nil {
				return nil, err
			}
			var counter policy.ActionCounter
			if h.Store != nil {
				counter = h.Store
			}
			e, err := policy.NewRuleEngine(cfg, counter)
			if err != nil {
				return nil, err
			}
			if h.Log != nil {
				h.Log.Info("rule-based policy", "version", e.Base.Version, "rules", e.RuleNames(),
					"default_environment", e.Base.Environment)
			}
			return e, nil
		}))
	plugin.Register(plugin.Grader, plugin.StaticDefinition("grounded", "v1.0.0", "exact cause label supported by a successful target observation", nil,
		func(context.Context, *plugin.Host, plugin.Config) (eval.Grader, error) {
			return eval.CauseGrader{}, nil
		}))
	plugin.Register(plugin.Grader, plugin.StaticDefinition("substring", "v1.0.0", "root cause hit = answer contains a ground-truth label (case-insensitive)", nil,
		func(context.Context, *plugin.Host, plugin.Config) (eval.Grader, error) {
			return eval.SubstringGrader, nil
		}))
	plugin.Register(plugin.Job, plugin.BackgroundDefinition("rollout_monitor", "v1.0.0", "auto-rolls back canaries that breach guardrails",
		plugin.StrictConfig[IntervalConfig](),
		func(_ context.Context, h *plugin.Host, c plugin.Config) (plugin.Task, error) {
			cfg := IntervalConfig{Interval: plugin.Duration(time.Minute)}
			if err := c.Decode(&cfg); err != nil {
				return nil, err
			}
			if h.Eval == nil {
				return nil, errors.New("evaluation service unavailable")
			}
			svc, every := h.Eval, cfg.Interval.D()
			return plugin.TaskFunc(func(ctx context.Context) error { return svc.Run(ctx, every) }), nil
		}))
	plugin.Register(plugin.Job, plugin.BackgroundDefinition("reasoning_improver", "v1.0.0", "proposes reasoning-layer profile candidates from measured reasoning quality; never approves or promotes",
		plugin.StrictConfig[ImproverConfig](),
		func(_ context.Context, h *plugin.Host, c plugin.Config) (plugin.Task, error) {
			cfg := ImproverConfig{Interval: plugin.Duration(6 * time.Hour), Window: plugin.Duration(7 * 24 * time.Hour)}
			if err := c.Decode(&cfg); err != nil {
				return nil, err
			}
			if h.Eval == nil {
				return nil, errors.New("evaluation service unavailable")
			}
			ic := cfg.Config
			ic.Window = cfg.Window.D()
			if err := ic.Validate(); err != nil {
				return nil, err
			}
			im := &improve.Improver{Config: ic, Store: h.Store, Evolution: h.Eval, Log: h.Log.With("job", "reasoning_improver")}
			if cfg.InducerModelAlias != "" {
				if h.OfflineGateway == nil {
					return nil, errors.New("playbook induction needs the offline model gateway")
				}
				im.Inducer = &improve.ModelInducer{Gateway: h.OfflineGateway, Alias: cfg.InducerModelAlias}
			}
			every := cfg.Interval.D()
			return plugin.TaskFunc(func(ctx context.Context) error { return im.Run(ctx, every) }), nil
		}))
	plugin.Register(plugin.Job, plugin.BackgroundDefinition("retention", "v1.0.0", "deletes published outbox rows, expired segments/memories and old audit entries",
		plugin.StrictConfig[RetentionConfig](),
		func(_ context.Context, h *plugin.Host, c plugin.Config) (plugin.Task, error) {
			cfg := RetentionConfig{Interval: plugin.Duration(5 * time.Minute), OutboxRetention: plugin.Duration(24 * time.Hour)}
			if err := c.Decode(&cfg); err != nil {
				return nil, err
			}
			return &retention.Cleaner{Store: h.Store, Artifacts: h.Artifacts, Log: h.Log, Observer: h.Metrics,
				Cfg: retention.Config{Interval: cfg.Interval.D(), OutboxRetention: cfg.OutboxRetention.D(),
					AuditRetention: cfg.AuditRetention.D(), ReasoningRetention: cfg.ReasoningRetention.D(), Batch: cfg.Batch}}, nil
		}))
}
