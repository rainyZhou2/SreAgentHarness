package policy

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/flow"
	"go-sre-harness/internal/tools"
)

// ExprRule is a CEL-like predicate rule evaluated over the typed intent
// environment {tenant_id, tool, risk, environment, target, args, hour_utc,
// weekday_utc} (§1.3 / §9.1 #2).
//
// If Required is true and Expr fails to compile (or fails at evaluation time),
// the engine fails closed (Deny) so broken security predicates never silently
// fall open.
type ExprRule struct {
	Name      string  `json:"name"`
	Expr      string  `json:"expr"`
	Effect    Verdict `json:"effect"`
	Approvals int     `json:"approvals,omitempty"`
	Reason    string  `json:"reason,omitempty"`
	Required  bool    `json:"required,omitempty"`
}

type compiledExprRule struct {
	ExprRule
	compiled   flow.Expr
	compileErr error
}

// ShadowPolicyComparison records the side-by-side decision of the existing
// RuleEngine and a candidate expression policy without altering enforcement
// while in shadow mode (§9.1 #2).
type ShadowPolicyComparison struct {
	PrimaryVerdict Verdict  `json:"primary_verdict"`
	ShadowVerdict  Verdict  `json:"shadow_verdict"`
	Diverged       bool     `json:"diverged"`
	MatchedExprs   []string `json:"matched_exprs,omitempty"`
	ShadowReason   string   `json:"shadow_reason,omitempty"`
}

// ShadowExprGate evaluates ExprRules alongside a primary Gate.
//
// In Shadow mode (Enforce=false), Primary decides while ShadowComparison
// records divergences and observers are notified; however, if a Required
// expression rule failed compilation, writes (R1/R2/R3) are still refused
// fail-closed (§9.1 #2: "必需策略编译失败均拒绝写入").
// In Enforce mode (Enforce=true), the stricter of Primary and ExprRules wins.
type ShadowExprGate struct {
	Primary  Gate
	Enforce  bool
	Observer func(req Request, cmp ShadowPolicyComparison)
	rules    []compiledExprRule
}

var (
	_ Gate                = (*ShadowExprGate)(nil)
	_ ContextGate         = (*ShadowExprGate)(nil)
	_ EnvironmentResolver = (*ShadowExprGate)(nil)
)

// NewShadowExprGate compiles expression rules. Non-required compile errors are
// returned immediately; Required rules with bad syntax also return an error,
// and BuildFailClosedExprGate can wrap broken required rules so runtime write
// attempts fail closed even if loaded dynamically.
func NewShadowExprGate(primary Gate, rules []ExprRule, enforce bool) (*ShadowExprGate, error) {
	if primary == nil {
		primary = Default()
	}
	g := &ShadowExprGate{Primary: primary, Enforce: enforce}
	seen := map[string]bool{}
	for i, r := range rules {
		r.Name = strings.TrimSpace(r.Name)
		if r.Name == "" || seen[r.Name] {
			return nil, fmt.Errorf("expr policy rule %d: unique name is required", i)
		}
		seen[r.Name] = true
		switch r.Effect {
		case Allow, Deny:
			if r.Approvals != 0 {
				return nil, fmt.Errorf("expr policy rule %q: approvals only apply to require_approval", r.Name)
			}
		case RequireApproval:
			if r.Approvals == 0 {
				r.Approvals = 1
			}
			if r.Approvals < 1 || r.Approvals > 5 {
				return nil, fmt.Errorf("expr policy rule %q: approvals must be 1..5", r.Name)
			}
		default:
			return nil, fmt.Errorf("expr policy rule %q: invalid effect %q", r.Name, r.Effect)
		}
		compiled, err := flow.CompileExpr(strings.TrimSpace(r.Expr))
		if err != nil {
			if !r.Required {
				return nil, fmt.Errorf("expr policy rule %q compile failed: %w", r.Name, err)
			}
			g.rules = append(g.rules, compiledExprRule{ExprRule: r, compileErr: err})
			continue
		}
		g.rules = append(g.rules, compiledExprRule{ExprRule: r, compiled: compiled})
	}
	return g, nil
}

// HasCompileErrors reports whether any required rule failed compilation.
func (g *ShadowExprGate) HasCompileErrors() bool {
	for _, r := range g.rules {
		if r.compileErr != nil {
			return true
		}
	}
	return false
}

func (g *ShadowExprGate) Evaluate(desc *tools.Descriptor, target string) Decision {
	return g.EvaluateRequest(context.Background(), Request{Tool: desc, Target: target})
}

func (g *ShadowExprGate) BuildIntent(desc tools.Descriptor, call domain.ToolCall, inputHash string, d Decision) domain.ActionIntent {
	return g.Primary.BuildIntent(desc, call, inputHash, d)
}

func (g *ShadowExprGate) EnvironmentFor(desc tools.Descriptor, args json.RawMessage) string {
	if er, ok := g.Primary.(EnvironmentResolver); ok {
		return er.EnvironmentFor(desc, args)
	}
	return ""
}

func (g *ShadowExprGate) EvaluateRequest(ctx context.Context, req Request) Decision {
	primary := EvaluateRequest(ctx, g.Primary, req)
	if req.Tool == nil {
		return primary
	}
	isWrite := req.Tool.Risk.HasSideEffects()
	for _, r := range g.rules {
		if r.compileErr != nil && r.Required && isWrite {
			return Decision{
				Verdict:       Deny,
				Reason:        fmt.Sprintf("required expression policy %q failed to compile: %v", r.Name, r.compileErr),
				Risk:          req.Tool.Risk,
				PolicyVersion: primary.PolicyVersion,
				Environment:   primary.Environment,
			}
		}
	}

	shadow := g.evalShadow(req, primary)
	cmp := ShadowPolicyComparison{
		PrimaryVerdict: primary.Verdict,
		ShadowVerdict:  shadow.Verdict,
		Diverged:       primary.Verdict != shadow.Verdict || primary.RequiredApprovals != shadow.RequiredApprovals,
		MatchedExprs:   shadow.MatchedRules,
		ShadowReason:   shadow.Reason,
	}
	primary.Shadow = &cmp
	if g.Observer != nil {
		g.Observer(req, cmp)
	}
	if !g.Enforce {
		return primary
	}
	// Enforce mode: take the stricter decision between primary and shadow.
	if decisionRank(shadow) > decisionRank(primary) {
		shadow.Shadow = &cmp
		return shadow
	}
	return primary
}

func (g *ShadowExprGate) evalShadow(req Request, base Decision) Decision {
	req = req.withTarget()
	now := req.now().UTC()
	var args map[string]any
	if len(req.Args) > 0 {
		_ = json.Unmarshal(req.Args, &args)
	}
	if args == nil {
		args = map[string]any{}
	}
	env := base.Environment
	if env == "" {
		env = "production"
	}
	evalCtx := map[string]any{
		"tenant_id":   req.TenantID,
		"tool":        req.Tool.Name,
		"source":      req.Tool.Source,
		"risk":        string(req.Tool.Risk),
		"environment": env,
		"target":      req.Target,
		"args":        args,
		"hour_utc":    float64(now.Hour()),
		"weekday_utc": now.Weekday().String(),
	}

	d := base
	d.MatchedRules = nil
	var best *ExprRule
	for i := range g.rules {
		r := &g.rules[i]
		if r.compileErr != nil {
			continue
		}
		val, err := r.compiled.Eval(evalCtx)
		if err != nil {
			if r.Required && req.Tool.Risk.HasSideEffects() {
				return Decision{
					Verdict:       Deny,
					Reason:        fmt.Sprintf("required expression policy %q evaluation error: %v", r.Name, err),
					Risk:          req.Tool.Risk,
					PolicyVersion: base.PolicyVersion,
					Environment:   env,
				}
			}
			continue
		}
		matched, ok := val.(bool)
		if !ok || !matched {
			continue
		}
		d.MatchedRules = append(d.MatchedRules, r.Name)
		if best == nil || exprSeverity(*r) > exprSeverity(compiledExprRule{ExprRule: *best}) {
			cp := r.ExprRule
			best = &cp
		}
	}
	if best == nil {
		return d
	}
	reason := best.Reason
	if reason == "" {
		reason = fmt.Sprintf("matched expression rule %q", best.Name)
	} else {
		reason = fmt.Sprintf("expression rule %q: %s", best.Name, reason)
	}
	d.Verdict = best.Effect
	d.Reason = reason
	d.RequiredApprovals = 0
	if best.Effect == RequireApproval {
		d.RequiredApprovals = best.Approvals
	}
	return d
}

func exprSeverity(r compiledExprRule) int {
	switch r.Effect {
	case Deny:
		return 100
	case RequireApproval:
		return 10 + r.Approvals
	default:
		return 1
	}
}

func decisionRank(d Decision) int {
	switch d.Verdict {
	case Deny:
		return 100
	case RequireApproval:
		return 10 + max(d.RequiredApprovals, 1)
	default:
		return 1
	}
}
