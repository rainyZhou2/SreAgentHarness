package sre

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/traceproof"
)

type ETraceConfig struct {
	capability.HTTPConfig
	Services map[string]TraceBinding `json:"services"`
}
type TraceBinding struct {
	Service   string `json:"service"`
	Job       string `json:"job_id"`
	Namespace string `json:"namespace"`
}
type traceSource struct {
	client   *capability.Client
	tenant   string
	bindings map[string]TraceBinding
}

func bindTrace(cfg ETraceConfig, i *inference, tenant string) error {
	if tenant == "" || i == nil || len(cfg.Services) == 0 {
		return fmt.Errorf("etrace requires tenant and inference services")
	}
	c, err := capability.NewClient(cfg.HTTPConfig)
	if err != nil {
		return err
	}
	t := &traceSource{client: c, tenant: tenant, bindings: map[string]TraceBinding{}}
	for ref, b := range cfg.Services {
		if _, ok := i.byRef[ref]; !ok || b.Service == "" || b.Job == "" || !dns1123.MatchString(b.Namespace) {
			return fmt.Errorf("invalid etrace service binding for %s", ref)
		}
		t.bindings[ref] = b
	}
	i.trace = t
	return nil
}

func (t *traceSource) tool() tools.Tool {
	return &tools.Func{Desc: tools.Descriptor{Name: "inference.trace", Version: "1", Risk: domain.RiskR0, Trust: "T3", Source: "native", TargetArg: "service",
		Description: "Correlate a request and execution spans with eTrace waits and optionally a completed diagnosis. Dependencies do not establish incident root cause.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"service":{"type":"string"},"trace_id":{"type":"string","pattern":"^[0-9a-f]{32}$"},"from":{"type":"string"},"to":{"type":"string"},"diagnosis_id":{"type":"string","pattern":"^[a-zA-Z0-9_-]{1,128}$"}},"required":["service","trace_id","from","to"],"additionalProperties":false}`)}, Fn: t.read}
}

var traceIDPattern = regexp.MustCompile("^[0-9a-f]{32}$")
var diagnosisIDPattern = regexp.MustCompile("^[A-Za-z0-9_-]{1,128}$")

type requestSpan struct {
	ID      string            `json:"span_id"`
	Start   time.Time         `json:"start"`
	End     time.Time         `json:"end"`
	Phase   string            `json:"phase,omitempty"`
	Batch   string            `json:"batch_id,omitempty"`
	Request string            `json:"request_id,omitempty"`
	Waits   []traceproof.Wait `json:"host_waits,omitempty"`
}

func (t *traceSource) read(ctx context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
	var a struct {
		Service   string
		Trace     string `json:"trace_id"`
		Diagnosis string `json:"diagnosis_id"`
		From, To  time.Time
	}
	if json.Unmarshal(args, &a) != nil || !traceIDPattern.MatchString(a.Trace) || strings.Trim(a.Trace, "0") == "" || a.From.IsZero() || !a.From.Before(a.To) || a.To.Sub(a.From) > time.Hour || a.Diagnosis != "" && !diagnosisIDPattern.MatchString(a.Diagnosis) {
		return nil, fmt.Errorf("%w: invalid trace context or time bounds", domain.ErrNotDispatched)
	}
	b, ok := t.bindings[a.Service]
	if !ok {
		return nil, fmt.Errorf("%w: trace service is not configured", domain.ErrNotDispatched)
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var response struct {
		Trace   string `json:"trace_id"`
		Partial string
		Spans   []traceproof.Span
	}
	q := url.Values{"namespace": {b.Namespace}, "from": {a.From.UTC().Format(time.RFC3339Nano)}, "to": {a.To.UTC().Format(time.RFC3339Nano)}, "limit": {"256"}}
	if err := t.client.Get(ctx, "/api/v1/traces/"+a.Trace+"/offcpu", q, &response); err != nil {
		return nil, err
	}
	if response.Trace != a.Trace {
		return nil, fmt.Errorf("trace identity mismatch")
	}
	var spans []traceproof.Span
	var filtered []requestSpan
	partial := response.Partial != ""
	seen := map[string]bool{}
	waits := 0
	for _, s := range response.Spans {
		if s.Service != b.Service || s.ID == "" || !s.Start.Before(s.End) || !s.Start.Before(a.To) || !s.End.After(a.From) {
			continue
		}
		if seen[s.ID] || len(spans) >= 128 {
			return nil, fmt.Errorf("ambiguous or oversized trace")
		}
		seen[s.ID] = true
		out := requestSpan{ID: s.ID, Start: s.Start, End: s.End, Phase: s.Attributes["inference.phase"], Batch: s.Attributes["batch.id"], Request: s.Attributes["request.id"]}
		for _, e := range s.Events {
			if e.Trace != a.Trace || e.Span != s.ID || !e.Start.Before(e.End) || e.Start.Before(s.Start) || e.End.After(s.End) || e.Start.Before(a.From) || e.End.After(a.To) || e.Thread <= 0 || e.Node == "" {
				partial = true
				continue
			}
			waits++
			if waits >= 256 {
				partial = true
				break
			}
			out.Waits = append(out.Waits, e)
		}
		if s.Start.Before(a.From) || s.End.After(a.To) {
			partial = true
		}
		spans = append(spans, s)
		filtered = append(filtered, out)
	}
	if len(spans) == 0 {
		return nil, fmt.Errorf("no matching execution spans")
	}
	result := map[string]any{"service": a.Service, "trace_id": a.Trace, "spans": filtered, "partial": partial, "wait_relation": "correlation"}
	if a.Diagnosis != "" {
		g, err := t.graph(ctx, a.Diagnosis, b.Job)
		if err != nil {
			return nil, err
		}
		proof, err := traceproof.Link(g, spans, partial)
		if err != nil {
			return nil, err
		}
		result["diagnosis_id"], result["proof"] = a.Diagnosis, proof
	}
	data, err := json.Marshal(result)
	if len(data) > 128<<10 {
		return nil, fmt.Errorf("trace evidence exceeds output limit")
	}
	return data, err
}

func (t *traceSource) graph(ctx context.Context, id, job string) (traceproof.Graph, error) {
	var g traceproof.Graph
	path := "/api/v1/diagnoses/" + id
	if err := t.client.Get(ctx, path, nil, &g); err != nil {
		return g, err
	}
	if g.Tenant != t.tenant || g.Job != job || g.Revision == 0 || g.Status != "COMPLETE" && g.Status != "PARTIAL" {
		return g, fmt.Errorf("diagnosis scope or revision unavailable")
	}
	for _, kind := range []string{"nodes", "edges"} {
		for offset := 0; ; {
			var page struct {
				Revision  uint64 `json:"graph_revision,string"`
				Next      *int   `json:"next_offset"`
				Status    string
				Truncated bool
				Nodes     []traceproof.Node
				Edges     []traceproof.Edge
			}
			q := url.Values{"type": {kind}, "limit": {"250"}, "revision": {strconv.FormatUint(g.Revision, 10)}, "offset": {strconv.Itoa(offset)}}
			if err := t.client.Get(ctx, path+"/graph", q, &page); err != nil {
				return g, err
			}
			if page.Revision != g.Revision || page.Status != g.Status || page.Truncated != g.Truncated {
				return g, fmt.Errorf("diagnosis changed while reading")
			}
			count := len(page.Nodes) + len(page.Edges)
			if count > 250 || offset+count > 2000 || kind == "nodes" && page.Nodes == nil || kind == "edges" && page.Edges == nil || len(page.Nodes) > 0 && len(page.Edges) > 0 {
				return g, fmt.Errorf("invalid or oversized graph page")
			}
			g.Nodes = append(g.Nodes, page.Nodes...)
			g.Edges = append(g.Edges, page.Edges...)
			if page.Next == nil {
				break
			}
			if count == 0 || *page.Next != offset+count || offset+count >= 2000 {
				return g, fmt.Errorf("invalid graph continuation")
			}
			offset = *page.Next
		}
	}
	return g, nil
}
