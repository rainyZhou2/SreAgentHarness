package sre

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/quota"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/world"
)

// TrafficConfig configures traffic management on Istio VirtualServices,
// through the same API server client (and namespace allowlist and dry-run
// default) as the Kubernetes capability.
type TrafficConfig struct {
	Failover map[string]FailoverRoute `json:"failover,omitempty"`
	// MaxStep bounds the weight moved onto any one destination per action
	// (default 100: a full shift is allowed, but stays R2 + approval).
	MaxStep int `json:"max_step,omitempty"`
}

type traffic struct {
	capability.Base
	cfg     TrafficConfig
	p       promAPI
	version string
	k       *kube
}

func newTraffic(cfg TrafficConfig, k *kube) *traffic {
	if cfg.MaxStep <= 0 || cfg.MaxStep > 100 {
		cfg.MaxStep = 100
	}
	cfg.Failover = maps.Clone(cfg.Failover)
	return &traffic{cfg: cfg, k: k}
}

func (t *traffic) ID() string      { return "traffic" }
func (t *traffic) Version() string { return "1" }

func vsCollectionPath(ns string) string {
	return "/apis/networking.istio.io/v1beta1/namespaces/" + ns + "/virtualservices"
}

func vsPath(ns, name string) string { return vsCollectionPath(ns) + "/" + name }

func (t *traffic) RegisterWorld(r capability.WorldRegistry) error {
	return r.AddCollector("routes", 30*time.Second, capability.CollectorFunc(t.collect))
}

func (t *traffic) collect(ctx context.Context, _ time.Time) (capability.Observation, error) {
	var o capability.Observation
	type routeMetadata struct {
		Metadata objMeta `json:"metadata"`
	}
	for _, ns := range t.k.namespaces() {
		routes, err := listAll[routeMetadata](ctx, t.k, vsCollectionPath(ns), nil, 2000)
		if err != nil {
			return o, fmt.Errorf("list virtualservices in %s: %w", ns, err)
		}
		for _, r := range routes {
			m := r.Metadata
			if m.UID == "" || m.Generation < 1 || m.Namespace != ns || !dns1123.MatchString(m.Name) {
				return o, fmt.Errorf("invalid virtualservice identity or generation in %s", ns)
			}
			ref := "virtualservice://" + ns + "/" + m.Name
			observeKubeIdentity(&o, ref, "virtualservice", m)
			o.Facts = append(o.Facts, fact(ref, "generation", strconv.FormatInt(m.Generation, 10), world.TrustFirstParty))
		}
	}
	return o, nil
}

// virtualService keeps the raw object so updates preserve fields we do not
// model.
type virtualService struct {
	raw  map[string]any
	meta objMeta
}

func (t *traffic) get(ctx context.Context, ns, name string) (virtualService, error) {
	var raw map[string]any
	if err := t.k.c.Get(ctx, vsPath(ns, name), nil, &raw); err != nil {
		return virtualService{}, err
	}
	var vs virtualService
	vs.raw = raw
	b, _ := json.Marshal(raw["metadata"])
	_ = json.Unmarshal(b, &vs.meta)
	return vs, nil
}

// destination is one weighted route destination.
type destination struct {
	Host   string `json:"host"`
	Subset string `json:"subset,omitempty"`
	Weight int    `json:"weight"`
}

func (d destination) key() string {
	if d.Subset != "" {
		return d.Subset
	}
	return d.Host
}

// httpRoutes returns the http routes and, for each, its destinations.
func (vs virtualService) httpRoutes() ([]map[string]any, [][]destination) {
	spec, _ := vs.raw["spec"].(map[string]any)
	list, _ := spec["http"].([]any)
	var routes []map[string]any
	var dests [][]destination
	for _, r := range list {
		m, ok := r.(map[string]any)
		if !ok {
			continue
		}
		var ds []destination
		rs, _ := m["route"].([]any)
		for _, x := range rs {
			rm, _ := x.(map[string]any)
			dm, _ := rm["destination"].(map[string]any)
			d := destination{}
			d.Host, _ = dm["host"].(string)
			d.Subset, _ = dm["subset"].(string)
			if w, ok := rm["weight"].(float64); ok {
				d.Weight = int(w)
			} else if len(rs) == 1 {
				d.Weight = 100
			}
			ds = append(ds, d)
		}
		routes = append(routes, m)
		dests = append(dests, ds)
	}
	return routes, dests
}

func (t *traffic) RegisterTools(r capability.ToolRegistry) error {
	return r.AddTool(&tools.Func{Desc: tools.Descriptor{Name: "traffic.routes", Version: "1", Risk: domain.RiskR0, Trust: "T2",
		Source: "native", TargetArg: "namespace,name",
		Description: "HTTP routes of an Istio VirtualService with destination weights.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"namespace":{"type":"string"},"name":{"type":"string"}},` +
			`"required":["namespace","name"],"additionalProperties":false}`)},
		Fn: t.toolRoutes})
}

func (t *traffic) toolRoutes(ctx context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
	var a struct{ Namespace, Name string }
	if err := json.Unmarshal(args, &a); err != nil {
		return nil, fmt.Errorf("%w: %v", domain.ErrNotDispatched, err)
	}
	ns, name, err := t.k.nsName("virtualservice://"+a.Namespace+"/"+a.Name, "virtualservice")
	if err != nil {
		return nil, fmt.Errorf("%w: %v", domain.ErrNotDispatched, err)
	}
	vs, err := t.get(ctx, ns, name)
	if err != nil {
		return nil, err
	}
	routes, dests := vs.httpRoutes()
	type route struct {
		Name         string        `json:"name,omitempty"`
		Destinations []destination `json:"destinations"`
	}
	out := []route{}
	for i, r := range routes {
		n, _ := r["name"].(string)
		out = append(out, route{n, dests[i]})
	}
	return json.Marshal(map[string]any{"virtualservice": ns + "/" + name, "generation": vs.meta.Generation, "routes": out})
}

func (t *traffic) RegisterActions(r capability.ActionRegistry) error {
	return r.AddAction(&trafficShift{t})
}

// ---- traffic.shift ----

type trafficShift struct{ t *traffic }

func (a *trafficShift) Descriptor() action.Descriptor {
	version := "2"
	if a.t != nil && a.t.version != "" {
		version = a.t.version
	}
	return action.Descriptor{Name: "traffic.shift", Version: version, ResourceKinds: []string{"virtualservice"}, Risk: domain.RiskR2,
		Description: "Set destination weights (summing to 100) on one HTTP route of an Istio VirtualService.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"route":{"type":"string"},` +
			`"weights":{"type":"object","additionalProperties":{"type":"integer","minimum":0,"maximum":100}}},` +
			`"required":["weights"],"additionalProperties":false}`),
		IdempotencyMode: action.IdemQueryBeforeRetry, SupportsDryRun: true, VersionFact: "generation", BlastRadius: "service",
		Timeout: time.Minute}
}

type shiftArgs struct {
	Route   string         `json:"route"`
	Weights map[string]int `json:"weights"`
}

// plan resolves the route and checks the new weights against it.
func (a *trafficShift) plan(ctx context.Context, p action.Plan) (string, string, virtualService, int, shiftArgs, error) {
	var args shiftArgs
	ns, name, err := a.t.k.nsName(p.TargetRef, "virtualservice")
	if err != nil {
		return "", "", virtualService{}, 0, args, capability.NotApplied("%v", err)
	}
	if err := parseArgs(p, &args); err != nil {
		return ns, name, virtualService{}, 0, args, err
	}
	vs, err := a.t.get(ctx, ns, name)
	if err != nil {
		return ns, name, vs, 0, args, capability.BeforeWrite(err)
	}
	if !sameProviderObject(p, vs.meta) || vs.meta.UID == "" || vs.meta.ResourceVersion == "" || vs.meta.Generation < 1 {
		return ns, name, vs, 0, args, capability.NotApplied("virtualservice identity or resource version changed or is unavailable")
	}
	if p.TargetVersion != "" && p.TargetVersion != strconv.FormatInt(vs.meta.Generation, 10) {
		return ns, name, vs, 0, args, capability.NotApplied("virtualservice changed: generation %d, plan pinned %s",
			vs.meta.Generation, p.TargetVersion)
	}
	routes, dests := vs.httpRoutes()
	idx := routeIndex(routes, args.Route)
	if idx < 0 {
		return ns, name, vs, 0, args, capability.NotApplied("route %q not found (or ambiguous: %d routes)", args.Route, len(routes))
	}
	sum := 0
	for _, w := range args.Weights {
		if w < 0 || w > 100 {
			return ns, name, vs, idx, args, capability.NotApplied("weights must be 0-100")
		}
		sum += w
	}
	if sum != 100 {
		return ns, name, vs, idx, args, capability.NotApplied("weights sum to %d, not 100", sum)
	}
	cur := map[string]int{}
	for _, d := range dests[idx] {
		if _, duplicate := cur[d.key()]; duplicate || d.key() == "" {
			return ns, name, vs, idx, args, capability.NotApplied("ambiguous destination %q", d.key())
		}
		cur[d.key()] = d.Weight
	}
	if len(cur) != len(args.Weights) {
		return ns, name, vs, idx, args, capability.NotApplied("weights must name every destination of the route: %v", keys(cur))
	}
	for k, w := range args.Weights {
		old, ok := cur[k]
		if !ok {
			return ns, name, vs, idx, args, capability.NotApplied("route has no destination %q (have %v)", k, keys(cur))
		}
		if w-old > a.t.cfg.MaxStep {
			return ns, name, vs, idx, args, capability.NotApplied("moving %d%% onto %s exceeds max_step %d", w-old, k, a.t.cfg.MaxStep)
		}
	}
	return ns, name, vs, idx, args, nil
}

func routeIndex(routes []map[string]any, name string) int {
	if name == "" && len(routes) == 1 {
		return 0
	}
	index := -1
	for i, r := range routes {
		if n, _ := r["name"].(string); name != "" && n == name {
			if index >= 0 {
				return -1
			}
			index = i
		}
	}
	return index
}

func keys(m map[string]int) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (a *trafficShift) Preflight(ctx context.Context, p action.Plan) (action.PreflightResult, error) {
	_, _, vs, idx, args, err := a.plan(ctx, p)
	if err != nil {
		return refused(err.Error()), nil
	}
	quotes, err := a.failoverQuote(ctx, p, vs, idx, args)
	if err != nil {
		if len(p.Resources) > 0 {
			return action.PreflightResult{}, err
		}
		return refused(err.Error()), nil
	}
	_, dests := vs.httpRoutes()
	var diffs []action.FieldDiff
	if idx >= 0 && idx < len(dests) {
		for _, d := range dests[idx] {
			after := args.Weights[d.key()]
			if after != d.Weight {
				diffs = append(diffs, action.FieldDiff{
					Field:  "spec.http.route[" + d.key() + "].weight",
					Before: strconv.Itoa(d.Weight),
					After:  strconv.Itoa(after),
				})
			}
		}
	}
	prov := action.PreviewLocalComputed
	if a.t.k.dryRun {
		prov = action.PreviewServerDryRun
	}
	return action.PreflightResult{
		Allowed:       true,
		Resources:     quotes,
		TargetVersion: strconv.FormatInt(vs.meta.Generation, 10),
		EvidenceRefs:  []string{p.TargetRef + "@" + vs.meta.ResourceVersion},
		Preview: &action.ChangePreview{
			Provenance:           prov,
			Diffs:                diffs,
			EstimatedImpact:      "shift Istio VirtualService route traffic weights within remote headroom budget",
			RollbackPrerequisite: "separate approved traffic.shift after verifying local capacity and route topology",
			IrreversibleRisk:     "shifted requests execute on destination region caches and tenant pools",
		},
	}, nil
}

func (a *trafficShift) Execute(ctx context.Context, p action.Plan, key string) (json.RawMessage, error) {
	if p.TargetUID == "" || p.TargetVersion == "" {
		return nil, capability.NotApplied("virtualservice UID and generation are required")
	}
	ns, name, vs, idx, args, err := a.plan(ctx, p)
	if err != nil {
		return nil, capability.BeforeWrite(err)
	}
	if annotated(vs.meta, key) {
		return json.Marshal(map[string]any{"already_applied": true})
	}
	quotes, err := a.failoverQuote(ctx, p, vs, idx, args)
	if err != nil {
		return nil, capability.BeforeWrite(err)
	}
	needs, err := quota.Demands(quotes)
	if err != nil || !slices.Equal(needs, p.Resources) {
		return nil, capability.NotApplied("remote capacity reservation changed")
	}
	routes, _ := vs.httpRoutes()
	rs, _ := routes[idx]["route"].([]any)
	for _, x := range rs {
		rm, _ := x.(map[string]any)
		dm, _ := rm["destination"].(map[string]any)
		d := destination{}
		d.Host, _ = dm["host"].(string)
		d.Subset, _ = dm["subset"].(string)
		rm["weight"] = args.Weights[d.key()]
	}
	md, _ := vs.raw["metadata"].(map[string]any)
	ann, _ := md["annotations"].(map[string]any)
	if ann == nil {
		ann = map[string]any{}
		md["annotations"] = ann
	}
	ann[effectKeyAnno] = key
	if len(quotes) > 0 {
		ann[shiftTime] = strconv.FormatInt(time.Now().Unix(), 10)
	}
	// PUT with the resourceVersion read above: a concurrent change fails
	// with 409 (refused, nothing applied) instead of being overwritten.
	err = a.t.k.c.Do(ctx, capability.Request{Method: http.MethodPut, Path: vsPath(ns, name), Query: a.t.k.writeQuery(),
		Body: vs.raw}, nil)
	if err != nil {
		return nil, capability.ActionError(err)
	}
	return a.t.k.actionResult(map[string]any{"virtualservice": ns + "/" + name, "weights": args.Weights})
}

func (a *trafficShift) Inspect(ctx context.Context, p action.Plan) (action.InspectResult, error) {
	ns, name, err := a.t.k.nsName(p.TargetRef, "virtualservice")
	if err != nil {
		return action.InspectResult{}, err
	}
	vs, err := a.t.get(ctx, ns, name)
	if err != nil {
		return action.InspectResult{}, err
	}
	if !sameProviderObject(p, vs.meta) {
		return action.InspectResult{}, nil
	}
	ok := annotated(vs.meta, p.EffectKey)
	result := action.InspectResult{Applied: &ok}
	if ok {
		var args shiftArgs
		if err := parseArgs(p, &args); err != nil {
			return action.InspectResult{}, err
		}
		routes, destinations := vs.httpRoutes()
		i := routeIndex(routes, args.Route)
		ready := i >= 0 && len(destinations[i]) == len(args.Weights)
		if ready {
			for _, d := range destinations[i] {
				weight, known := args.Weights[d.key()]
				ready = ready && known && weight == d.Weight
			}
		}
		if cfg, protected := a.t.cfg.Failover[p.TargetRef]; ready && protected {
			stamp, err := strconv.ParseInt(vs.meta.Annotations[shiftTime], 10, 64)
			_, at, healthErr := a.t.headroom(ctx, cfg)
			_, shapeErr := cfg.current(vs, i)
			ready = shapeErr == nil && err == nil && stamp > 0 && healthErr == nil && at.Unix() > stamp
		}
		result.Ready = &ready
	}
	return result, nil
}
