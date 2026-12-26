package sre

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/tools"
)

var loggedStatus = regexp.MustCompile(`(?:^|[\s,{])"?(?:status|status_code|http_status)"?\s*[:=]\s*"?([1-5][0-9]{2})"?(?:[\s,}]|$)`)

func (c *kubernetes) logTool() tools.Tool {
	return &tools.Func{Desc: tools.Descriptor{Name: "k8s.log_summary", Version: "1", Risk: domain.RiskR0, Trust: "T3", Source: "native", TargetArg: "namespace,app",
		Description: "Sample recent pod logs by app label. Returns HTTP status counts only, up to 100 lines per pod over 60s, at most six pods. Logs may omit successful requests. Never infer request ratios from logs.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"namespace":{"type":"string"},"app":{"type":"string"},"container":{"type":"string"}},"required":["namespace","app"],"additionalProperties":false}`)}, Fn: c.logSummary}
}

func (c *kubernetes) logSummary(ctx context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
	var a struct{ Namespace, App, Container string }
	if !c.cfg.LogSummary || len(args) > 1024 || json.Unmarshal(args, &a) != nil || !c.k.ns[a.Namespace] ||
		len(a.App) > 63 || !dns1123.MatchString(a.App) ||
		a.Container != "" && (!dns1123.MatchString(a.Container) || len(a.Container) > 63) {
		return nil, fmt.Errorf("%w: invalid log scope", domain.ErrNotDispatched)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	path := "/api/v1/namespaces/" + a.Namespace + "/pods"
	pods, err := listAll[k8sPod](ctx, c.k, path, url.Values{"labelSelector": {"app=" + a.App}}, min(6, c.cfg.MaxPods))
	if err != nil {
		return nil, err
	}
	if len(pods) == 0 {
		return nil, fmt.Errorf("no pods for log sample")
	}
	q := url.Values{"tailLines": {"100"}, "limitBytes": {"32768"}, "sinceSeconds": {"60"}}
	if a.Container != "" {
		q.Set("container", a.Container)
	}
	type sample struct {
		Pod    string         `json:"pod"`
		Lines  int            `json:"lines"`
		Status map[string]int `json:"status_counts"`
	}
	var out []sample
	for _, p := range pods {
		m := p.Metadata
		if m.Namespace != a.Namespace || m.Labels["app"] != a.App || !dns1123.MatchString(m.Name) {
			return nil, fmt.Errorf("unexpected log target")
		}
		var raw json.RawMessage
		if err := c.k.c.Get(ctx, path+"/"+m.Name+"/log", q, &raw); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("pod log sample unavailable")
		}
		s := sample{Pod: m.Name, Status: map[string]int{}}
		for line := range strings.SplitSeq(string(raw), "\n") {
			if line == "" {
				continue
			}
			s.Lines++
			if match := loggedStatus.FindStringSubmatch(line); match != nil {
				s.Status[match[1]]++
			}
		}
		out = append(out, s)
	}
	return json.Marshal(out)
}
