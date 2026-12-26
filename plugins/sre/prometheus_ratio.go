package sre

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/tools"
)

var ratioIdentifier = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]{0,127}$`)

type ratioRequest struct {
	Counter string            `json:"counter"`
	Outcome string            `json:"outcome_label"`
	Failure string            `json:"failure"`
	Match   map[string]string `json:"match"`
	GroupBy []string          `json:"group_by"`
	Window  int               `json:"window_seconds"`
}

func (p *prometheus) ratioTool() tools.Tool {
	return &tools.Func{Desc: tools.Descriptor{Name: "prometheus.error_ratio", Version: "1", Risk: domain.RiskR0, Trust: "T3", Source: "native", TargetArg: "counter",
		Description: "Compute failed / total across all outcome values for a counter. Supply the outcome label name and its exact failure value. Returns both rates per second and a fraction per group. Use this instead of dividing vectors.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"counter":{"type":"string"},"outcome_label":{"type":"string"},"failure":{"type":"string"},"match":{"type":"object","additionalProperties":{"type":"string"}},"group_by":{"type":"array","maxItems":8,"items":{"type":"string"}},"window_seconds":{"type":"integer","minimum":10,"maximum":3600}},"required":["counter","outcome_label","failure","window_seconds"],"additionalProperties":false}`)}, Fn: p.errorRatio}
}

func (a ratioRequest) expression() (string, error) {
	valid := func(s string) bool { return ratioIdentifier.MatchString(s) && !strings.HasPrefix(s, "__") }
	if !valid(a.Counter) || !valid(a.Outcome) || a.Failure == "" || len(a.Failure) > 256 || a.Window < 10 || a.Window > 3600 || len(a.GroupBy) > 8 || len(a.Match) > 12 {
		return "", fmt.Errorf("%w: invalid counter, outcome or window", domain.ErrNotDispatched)
	}
	seen := map[string]bool{a.Outcome: true}
	for _, k := range a.GroupBy {
		if !valid(k) || seen[k] {
			return "", fmt.Errorf("%w: invalid grouping", domain.ErrNotDispatched)
		}
		seen[k] = true
	}
	var match []string
	for k, v := range a.Match {
		if !valid(k) || k == a.Outcome || len(v) > 256 || v == "" {
			return "", fmt.Errorf("%w: invalid matcher or filtered denominator", domain.ErrNotDispatched)
		}
		match = append(match, k+"="+strconv.Quote(v))
	}
	selector := a.Counter
	if len(match) > 0 {
		sort.Strings(match)
		selector += "{" + strings.Join(match, ",") + "}"
	}
	return fmt.Sprintf("sum by (%s) (rate(%s[%ds]))", strings.Join(append(a.GroupBy, a.Outcome), ","), selector, a.Window), nil
}

type measuredRatio struct {
	Labels map[string]string `json:"labels"`
	Failed float64           `json:"failed"`
	Total  float64           `json:"total"`
	Ratio  float64           `json:"ratio"`
}

func (p *prometheus) errorRatio(ctx context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
	var a ratioRequest
	if len(args) > 8192 || json.Unmarshal(args, &a) != nil {
		return nil, fmt.Errorf("%w: invalid error ratio input", domain.ErrNotDispatched)
	}
	expr, err := a.expression()
	if err != nil {
		return nil, err
	}
	at := time.Now().UTC().Truncate(time.Second)
	var m promMatrix
	if err = p.c.Get(ctx, "/api/v1/query", url.Values{"query": {expr}, "time": {strconv.FormatInt(at.Unix(), 10)}}, &m); err != nil {
		return nil, err
	}
	if m.Status != "success" || m.Data.ResultType != "vector" || len(m.Warnings) > 0 || len(m.Data.Result) == 0 || len(m.Data.Result) > p.cfg.MaxSeries {
		return nil, fmt.Errorf("prometheus: missing, partial or oversized outcome vector")
	}
	groups := map[string]*measuredRatio{}
	seen := map[string]bool{}
	for _, r := range m.Data.Result {
		v, err := sampleOf(r.Value)
		outcome := r.Metric[a.Outcome]
		if err != nil || !v.T.Equal(at) || v.V < 0 || math.IsInf(v.V, 0) || math.IsNaN(v.V) || outcome == "" || len(r.Metric) != len(a.GroupBy)+1 {
			return nil, fmt.Errorf("prometheus: invalid outcome series")
		}
		labels := map[string]string{}
		for _, k := range a.GroupBy {
			if r.Metric[k] == "" {
				return nil, fmt.Errorf("prometheus: missing group label")
			}
			labels[k] = r.Metric[k]
		}
		keyBytes, err := json.Marshal(labels)
		if err != nil {
			return nil, err
		}
		key := string(keyBytes)
		if seen[key+"\x00"+outcome] {
			return nil, fmt.Errorf("prometheus: duplicate outcome series")
		}
		seen[key+"\x00"+outcome] = true
		if groups[key] == nil {
			groups[key] = &measuredRatio{Labels: labels}
		}
		g := groups[key]
		g.Total += v.V
		if outcome == a.Failure {
			g.Failed = v.V
		}
	}
	var keys []string
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var out []measuredRatio
	for _, k := range keys {
		g := groups[k]
		if g.Total <= 0 || math.IsInf(g.Total, 0) || !seen[k+"\x00"+a.Failure] {
			return nil, fmt.Errorf("prometheus: no traffic or missing failure series, ratio unknown")
		}
		g.Ratio = g.Failed / g.Total
		out = append(out, *g)
	}
	return json.Marshal(struct {
		Groups      []measuredRatio `json:"groups"`
		Window      int             `json:"window_seconds"`
		EvaluatedAt time.Time       `json:"evaluated_at"`
	}{out, a.Window, at})
}
