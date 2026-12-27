package sre

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/world"
)

// KubernetesConfig configures the Kubernetes capability. It talks to the
// API server directly with a service-account token; namespaces must be
// allowlisted, and every write supports server-side dry-run (default ON:
// nothing changes until the operator sets dry_run=false).
type KubernetesConfig struct {
	capability.HTTPConfig
	ConfigTransitions []ConfigTransition `json:"config_transitions,omitempty"`
	InCluster         bool               `json:"in_cluster,omitempty"`
	Namespaces        []string           `json:"namespaces"`
	DryRun            *bool              `json:"dry_run,omitempty"`
	// ServiceLabel names the pod/deployment label that identifies the
	// service (default app.kubernetes.io/name, then app).
	ServiceLabel string `json:"service_label,omitempty"`
	// DiscoverServices reads Services and EndpointSlices in place of label guesses.
	DiscoverServices bool                `json:"discover_services,omitempty"`
	CollectEvery     capability.Duration `json:"collect_every,omitempty"`
	// MaxReplicas bounds deployment.scale (default 50); MaxScaleFactor the
	// change per action (default 2: at most double or halve).
	MaxReplicas    int     `json:"max_replicas,omitempty"`
	MaxScaleFactor float64 `json:"max_scale_factor,omitempty"`
	LogSummary     bool    `json:"log_summary,omitempty"`
	// MaxPods bounds the pods collected per namespace (default 2000).
	MaxPods int `json:"max_pods,omitempty"`
}

const (
	effectKeyAnno = "sre-harness.io/effect-key"
	revisionAnno  = "deployment.kubernetes.io/revision"
)

var dns1123 = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)

// kube is the API client shared by the Kubernetes and Traffic capabilities.
type kube struct {
	c      *capability.Client
	ns     map[string]bool
	dryRun bool
}

func newKube(cfg KubernetesConfig) (*kube, error) {
	if cfg.InCluster {
		if cfg.URL == "" {
			if h, p := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT"); h != "" {
				cfg.URL = "https://" + h + ":" + p
			}
		}
		if cfg.TokenFile == "" && cfg.Token == "" {
			cfg.TokenFile = "/var/run/secrets/kubernetes.io/serviceaccount/token"
		}
		if cfg.CAFile == "" && cfg.HTTP == nil {
			cfg.CAFile = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
		}
	}
	if len(cfg.Namespaces) == 0 {
		return nil, fmt.Errorf("kubernetes: namespaces allowlist is required")
	}
	c, err := capability.NewClient(cfg.HTTPConfig)
	if err != nil {
		return nil, fmt.Errorf("kubernetes: %w", err)
	}
	k := &kube{c: c, ns: map[string]bool{}, dryRun: cfg.DryRun == nil || *cfg.DryRun}
	for _, n := range cfg.Namespaces {
		if !dns1123.MatchString(n) {
			return nil, fmt.Errorf("kubernetes: namespace %q is not a DNS-1123 name", n)
		}
		k.ns[n] = true
	}
	return k, nil
}

func (k *kube) namespaces() []string {
	out := make([]string, 0, len(k.ns))
	for n := range k.ns {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// nsName splits "<scheme>://<ns>/<name>" and checks the allowlist.
func (k *kube) nsName(ref, scheme string) (string, string, error) {
	rest, ok := strings.CutPrefix(ref, scheme+"://")
	if !ok {
		return "", "", fmt.Errorf("target %q is not a %s:// ref", ref, scheme)
	}
	ns, name, ok := strings.Cut(rest, "/")
	if !ok || !dns1123.MatchString(ns) || !dns1123.MatchString(name) || strings.Contains(name, "/") {
		return "", "", fmt.Errorf("target %q must be %s://<namespace>/<name>", ref, scheme)
	}
	if !k.ns[ns] {
		return "", "", fmt.Errorf("namespace %q is not in the allowlist", ns)
	}
	return ns, name, nil
}

func (k *kube) writeQuery() url.Values {
	q := url.Values{"fieldManager": {"sre-harness"}}
	if k.dryRun {
		q.Set("dryRun", "All")
	}
	return q
}

func (k *kube) patch(ctx context.Context, path, ctype string, body any, out any) error {
	return k.c.Do(ctx, capability.Request{Method: http.MethodPatch, Path: path, Query: k.writeQuery(), Body: body,
		ContentType: ctype}, out)
}

func (k *kube) actionResult(result map[string]any) (json.RawMessage, error) {
	result["dry_run"] = k.dryRun
	data, err := json.Marshal(result)
	if err == nil && k.dryRun {
		return data, action.ErrSimulated
	}
	return data, err
}

// ---- API objects (the fields we read) ----

type objMeta struct {
	DeletionTimestamp *time.Time                              `json:"deletionTimestamp"`
	ManagedFields     []struct{ Manager, Subresource string } `json:"managedFields"`
	Name              string                                  `json:"name"`
	Namespace         string                                  `json:"namespace"`
	UID               string                                  `json:"uid"`
	Generation        int64                                   `json:"generation"`
	ResourceVersion   string                                  `json:"resourceVersion"`
	Labels            map[string]string                       `json:"labels"`
	Annotations       map[string]string                       `json:"annotations"`
	CreationTimestamp time.Time                               `json:"creationTimestamp"`
	OwnerReferences   []struct {
		Kind       string `json:"kind"`
		Name       string `json:"name"`
		UID        string `json:"uid"`
		Controller bool   `json:"controller"`
	} `json:"ownerReferences"`
}

type container struct {
	Name  string `json:"name"`
	Image string `json:"image"`
}

type podTemplate struct {
	Metadata objMeta    `json:"metadata"`
	Spec     v1.PodSpec `json:"spec"`
}

type k8sDeployment struct {
	Metadata objMeta `json:"metadata"`
	Spec     struct {
		Replicas *int32      `json:"replicas"`
		Paused   bool        `json:"paused"`
		Template podTemplate `json:"template"`
	} `json:"spec"`
	Status struct {
		ObservedGeneration int64 `json:"observedGeneration"`
		Replicas           int32 `json:"replicas"`
		ReadyReplicas      int32 `json:"readyReplicas"`
		AvailableReplicas  int32 `json:"availableReplicas"`
		UpdatedReplicas    int32 `json:"updatedReplicas"`
		Conditions         []struct {
			Type, Status, Reason, Message string
		} `json:"conditions"`
	} `json:"status"`
}

func (d k8sDeployment) replicas() int32 {
	if d.Spec.Replicas == nil {
		return 1
	}
	return *d.Spec.Replicas
}

func (d k8sDeployment) image(name string) (string, string) {
	for _, c := range d.Spec.Template.Spec.Containers {
		if name == "" || c.Name == name {
			return c.Name, c.Image
		}
	}
	return "", ""
}

type k8sReplicaSet struct {
	Metadata objMeta `json:"metadata"`
	Spec     struct {
		Template podTemplate `json:"template"`
	} `json:"spec"`
}

type k8sPod struct {
	Metadata objMeta `json:"metadata"`
	Spec     struct {
		NodeName   string      `json:"nodeName"`
		Containers []container `json:"containers"`
	} `json:"spec"`
	Status struct {
		Phase             string `json:"phase"`
		Reason            string `json:"reason"`
		ContainerStatuses []struct {
			Name         string `json:"name"`
			Ready        bool   `json:"ready"`
			RestartCount int32  `json:"restartCount"`
			State        struct {
				Waiting *struct{ Reason string } `json:"waiting"`
			} `json:"state"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

func (p k8sPod) ready() (bool, int32, string) {
	ready, restarts, waiting := len(p.Status.ContainerStatuses) > 0, int32(0), ""
	for _, c := range p.Status.ContainerStatuses {
		ready = ready && c.Ready
		restarts += c.RestartCount
		if c.State.Waiting != nil && waiting == "" {
			waiting = c.State.Waiting.Reason
		}
	}
	return ready, restarts, waiting
}

func (p k8sPod) owner() (string, string) {
	for _, o := range p.Metadata.OwnerReferences {
		if o.Controller {
			return o.Kind, o.Name
		}
	}
	return "", ""
}

type k8sNode struct {
	Metadata objMeta `json:"metadata"`
	Spec     struct {
		Unschedulable bool `json:"unschedulable"`
	} `json:"spec"`
	Status struct {
		Conditions []struct {
			Type               string    `json:"type"`
			Status             string    `json:"status"`
			Reason             string    `json:"reason"`
			LastTransitionTime time.Time `json:"lastTransitionTime"`
		} `json:"conditions"`
		NodeInfo struct {
			KubeletVersion string `json:"kubeletVersion"`
		} `json:"nodeInfo"`
	} `json:"status"`
}

func (n k8sNode) readyCondition() (string, time.Time) {
	for _, c := range n.Status.Conditions {
		if c.Type == "Ready" {
			return c.Status, c.LastTransitionTime
		}
	}
	return "Unknown", time.Time{}
}

type list[T any] struct {
	Items    []T `json:"items"`
	Metadata struct {
		Continue        string `json:"continue"`
		ResourceVersion string `json:"resourceVersion"`
	} `json:"metadata"`
}

// listAll pages through a list endpoint up to max items.
func listAll[T any](ctx context.Context, k *kube, path string, q url.Values, max int) ([]T, error) {
	return readKubeList[T](ctx, k, path, q, max, false)
}

func readKubeList[T any](ctx context.Context, k *kube, path string, q url.Values, max int, requireComplete bool) ([]T, error) {
	var out []T
	if q == nil {
		q = url.Values{}
	}
	q.Set("limit", "500")
	seen := make(map[string]bool)
	var version string
	for page := 0; ; page++ {
		if page >= 100 {
			return nil, errors.New("the Kubernetes list exceeded 100 pages")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var l list[T]
		if err := k.c.Get(ctx, path, q, &l); err != nil {
			if requireComplete {
				return nil, topologyReadError(err)
			}
			return nil, err
		}
		if requireComplete {
			if l.Items == nil || page > 0 && l.Metadata.ResourceVersion != version {
				return nil, errors.New("incomplete or inconsistent Kubernetes list")
			}
			version = l.Metadata.ResourceVersion
			if n := len(out) + len(l.Items); n > max || n == max && l.Metadata.Continue != "" {
				return nil, fmt.Errorf("the Kubernetes list exceeds %d items", max)
			}
		}
		out = append(out, l.Items...)
		if l.Metadata.Continue == "" || len(out) >= max {
			break
		}
		if seen[l.Metadata.Continue] || len(l.Metadata.Continue) > 8192 {
			return nil, errors.New("invalid Kubernetes list continuation")
		}
		seen[l.Metadata.Continue] = true
		q.Set("continue", l.Metadata.Continue)
	}
	if len(out) > max {
		out = out[:max]
	}
	return out, nil
}

func (k *kube) deployment(ctx context.Context, ns, name string) (k8sDeployment, error) {
	var d k8sDeployment
	err := k.c.Get(ctx, deploymentPath(ns, name), nil, &d)
	return d, err
}

func deploymentPath(ns, name string) string {
	return "/apis/apps/v1/namespaces/" + ns + "/deployments/" + name
}

type patchOperation struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value"`
}

func (k *kube) patchDeployment(ctx context.Context, ns, name string, meta objMeta, key string, change patchOperation, out any, extra ...patchOperation) error {
	return k.patchConditionally(ctx, deploymentPath(ns, name), meta, key, change, out, extra...)
}

func (k *kube) patchConditionally(ctx context.Context, path string, meta objMeta, key string, change patchOperation, out any, extra ...patchOperation) error {
	if meta.UID == "" || meta.ResourceVersion == "" {
		return capability.NotApplied("resource %s did not report its UID and resource version", path)
	}
	annotation := patchOperation{Op: "add", Path: "/metadata/annotations/sre-harness.io~1effect-key", Value: key}
	if meta.Annotations == nil {
		annotation = patchOperation{Op: "add", Path: "/metadata/annotations", Value: map[string]string{effectKeyAnno: key}}
	}
	operations := []patchOperation{
		{Op: "test", Path: "/metadata/uid", Value: meta.UID},
		{Op: "test", Path: "/metadata/resourceVersion", Value: meta.ResourceVersion},
		annotation,
		change,
	}
	return capability.ActionError(k.patch(ctx, path, "application/json-patch+json", append(operations, extra...), out))
}

// ---- capability ----

type kubernetes struct {
	capability.Base
	cfg                 KubernetesConfig
	k                   *kube
	managedScaleTargets map[string]string
}

func newKubernetes(cfg KubernetesConfig) (*kubernetes, error) {
	k, err := newKube(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.CollectEvery == 0 {
		cfg.CollectEvery = capability.Duration(30 * time.Second)
	}
	if cfg.MaxReplicas <= 0 {
		cfg.MaxReplicas = 50
	}
	if cfg.MaxScaleFactor <= 1 {
		cfg.MaxScaleFactor = 2
	}
	if cfg.MaxPods <= 0 {
		cfg.MaxPods = 2000
	}
	if cfg.DiscoverServices && cfg.CollectEvery.D() > time.Duration(1<<63-1)/3 {
		return nil, errors.New("kubernetes: collect_every exceeds topology lifetime range")
	}
	cfg.ConfigTransitions = append([]ConfigTransition(nil), cfg.ConfigTransitions...)
	c := &kubernetes{cfg: cfg, k: k}
	if err := c.changes().validate(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *kubernetes) changes() configChanges { return configChanges{c.k, c.cfg.ConfigTransitions} }

func (c *kubernetes) ID() string      { return "kubernetes" }
func (c *kubernetes) Version() string { return "1" }

func (c *kubernetes) RegisterWorld(r capability.WorldRegistry) error {
	if c.cfg.CollectEvery <= 0 {
		return nil
	}
	if len(c.cfg.ConfigTransitions) > 0 {
		if err := r.AddCollector("config-transitions", c.cfg.CollectEvery.D(), capability.CollectorFunc(c.changes().collect)); err != nil {
			return err
		}
	}
	return r.AddCollector("topology", c.cfg.CollectEvery.D(), capability.CollectorFunc(c.collect))
}

func (c *kubernetes) RegisterEvents(r capability.EventRegistry) error {
	if err := r.AddSource("kubernetes", capability.NormalizerFunc(c.normalize)); err != nil {
		return err
	}
	// Warnings about a resource attach to the open Work on that resource;
	// they never open one on their own (an alert does).
	return r.AddRule(eventing.Rule{Name: "kubernetes-warnings", Group: "service-health", Match: eventing.Predicate{Sources: []string{"kubernetes"},
		EventTypes: []string{"k8s.warning.*"}}, Key: "subject", Action: "attach"})
}

func (c *kubernetes) RegisterTools(r capability.ToolRegistry) error {
	if len(c.cfg.ConfigTransitions) > 0 {
		if err := r.AddTool(c.changes().tool()); err != nil {
			return err
		}
	}
	if c.cfg.LogSummary {
		if err := r.AddTool(c.logTool()); err != nil {
			return err
		}
	}
	for _, t := range []tools.Tool{
		&tools.Func{Desc: tools.Descriptor{Name: "k8s.describe", Version: "1", Risk: domain.RiskR0, Trust: "T2", Source: "native",
			TargetArg: "kind,namespace,name", Description: "Summarize a Deployment, Pod or Node. For a Deployment, include_history also looks up the last retained image for the named container (default: first).",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"kind":{"enum":["deployment","pod","node"]},` +
				`"namespace":{"type":"string"},"name":{"type":"string"},"container":{"type":"string"},"include_history":{"type":"boolean"}},"required":["kind","name"],"additionalProperties":false}`)},
			Fn: c.describe},
		&tools.Func{Desc: tools.Descriptor{Name: "k8s.events", Version: "1", Risk: domain.RiskR0, Trust: "T2", Source: "native",
			TargetArg: "namespace,name", Description: "Recent Kubernetes events of an object (newest first, at most 50).",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"namespace":{"type":"string"},"name":{"type":"string"}},` +
				`"required":["namespace","name"],"additionalProperties":false}`)},
			Fn: c.events},
	} {
		if err := r.AddTool(t); err != nil {
			return err
		}
	}
	return nil
}

func (c *kubernetes) RegisterActions(r capability.ActionRegistry) error {
	if len(c.cfg.ConfigTransitions) > 0 {
		if err := r.AddAction(c.changes()); err != nil {
			return err
		}
	}
	for _, e := range []action.Executor{&k8sRollback{c}, &k8sScale{c}, &nodeCordon{c}, &nodeDrain{c}} {
		if err := r.AddAction(e); err != nil {
			return err
		}
	}
	return nil
}

func (c *kubernetes) serviceOf(labels map[string]string, ns string) string {
	keys := []string{"app.kubernetes.io/name", "app"}
	if c.cfg.ServiceLabel != "" {
		keys = []string{c.cfg.ServiceLabel}
	}
	for _, k := range keys {
		if v := labels[k]; v != "" && dns1123.MatchString(v) {
			return "service://" + ns + "/" + v
		}
	}
	return ""
}

func fact(subj, pred, val string, trust string) world.Fact {
	return world.Fact{SubjectRef: subj, Predicate: pred, Value: cpkit.Truncate(val, 2000), TrustTier: trust}
}

func observeKubeIdentity(o *capability.Observation, ref, kind string, m objMeta) {
	if m.UID != "" {
		o.Entities = append(o.Entities, world.Entity{Ref: ref, Kind: kind,
			Attributes: map[string]string{action.AttrUID: m.UID, action.AttrProvider: "kubernetes"}})
	}
}

// collect maps deployments, pods and nodes into facts and the topology
// service -> deployment -> pod -> node.
func (c *kubernetes) collect(ctx context.Context, now time.Time) (capability.Observation, error) {
	var o capability.Observation
	if d, ok := capability.DelegationFrom(ctx); c.cfg.DiscoverServices && ok && (c.cfg.BoundTenant == "" || d.TenantID != c.cfg.BoundTenant) {
		return o, fmt.Errorf("%w: topology delegation must match the configured tenant", capability.ErrInvalid)
	}
	t2 := world.TrustFirstParty
	nodes, nodeIDs, err := topologyList(ctx, c, "", "/api/v1/nodes", 5000, func(n *k8sNode) objMeta { return n.Metadata })
	if err != nil {
		return o, fmt.Errorf("list nodes: %w", err)
	}
	for _, n := range nodes {
		ref := "node://" + n.Metadata.Name
		observeKubeIdentity(&o, ref, "node", n.Metadata)
		if n.Metadata.ResourceVersion != "" {
			o.Facts = append(o.Facts, fact(ref, "resource_version", n.Metadata.ResourceVersion, t2))
		}
		ready, since := n.readyCondition()
		o.Facts = append(o.Facts, fact(ref, "ready", strings.ToLower(ready), t2),
			fact(ref, "unschedulable", strconv.FormatBool(n.Spec.Unschedulable), t2),
			fact(ref, "kubelet_version", n.Status.NodeInfo.KubeletVersion, t2))
		if ready != "True" && !since.IsZero() {
			o.Events = append(o.Events, eventing.Envelope{ID: fmt.Sprintf("k8s:node-not-ready:%s:%d", n.Metadata.Name, since.Unix()),
				Source: "kubernetes", Type: "k8s.warning.node_not_ready", SubjectRef: ref,
				DedupKey: "k8s:node-not-ready:" + n.Metadata.Name, OccurredAt: since, ObservedAt: now, Confidence: 1,
				Labels: map[string]string{"node": n.Metadata.Name, "ready": ready}})
		}
	}
	for _, ns := range c.k.namespaces() {
		deps, deployIDs, err := topologyList(ctx, c, ns, "/apis/apps/v1/namespaces/"+ns+"/deployments", 2000, func(d *k8sDeployment) objMeta { return d.Metadata })
		if err != nil {
			return o, fmt.Errorf("list deployments in %s: %w", ns, err)
		}
		rsOwner := map[string]string{} // replicaset -> deployment
		rss, rsIDs, err := topologyList(ctx, c, ns, "/apis/apps/v1/namespaces/"+ns+"/replicasets", 10000, func(rs *kubeMetadata) objMeta { return rs.Metadata })
		if err != nil {
			return o, fmt.Errorf("list replicasets in %s: %w", ns, err)
		}
		for _, rs := range rss {
			if owner := topologyOwner(rs.Metadata, "Deployment", deployIDs); owner != "" {
				rsOwner[rs.Metadata.Name] = owner
			}
		}
		for _, d := range deps {
			ref := "deployment://" + ns + "/" + d.Metadata.Name
			observeKubeIdentity(&o, ref, "deployment", d.Metadata)
			_, img := d.image("")
			available := "false"
			for _, cnd := range d.Status.Conditions {
				if cnd.Type == "Available" && cnd.Status == "True" {
					available = "true"
				}
			}
			o.Facts = append(o.Facts, fact(ref, "image", img, t2),
				fact(ref, "generation", strconv.FormatInt(d.Metadata.Generation, 10), t2),
				fact(ref, "observed_generation", strconv.FormatInt(d.Status.ObservedGeneration, 10), t2),
				fact(ref, "replicas", strconv.Itoa(int(d.replicas())), t2),
				fact(ref, "ready_replicas", strconv.Itoa(int(d.Status.ReadyReplicas)), t2),
				fact(ref, "available", available, t2),
				fact(ref, "revision", d.Metadata.Annotations[revisionAnno], t2),
				fact(ref, "paused", strconv.FormatBool(d.Spec.Paused), t2))
			if svc := c.serviceOf(d.Spec.Template.Metadata.Labels, ns); !c.cfg.DiscoverServices && svc != "" {
				o.Relations = append(o.Relations, world.Relation{FromRef: svc, Type: "deployed_as", ToRef: ref})
				o.Facts = append(o.Facts, fact(svc, "deployment", ref, t2))
			}
		}
		pods, podIDs, err := topologyList(ctx, c, ns, "/api/v1/namespaces/"+ns+"/pods", c.cfg.MaxPods, func(p *k8sPod) objMeta { return p.Metadata })
		if err != nil {
			return o, fmt.Errorf("list pods in %s: %w", ns, err)
		}
		podDeployments := make(map[string]string)
		for _, p := range pods {
			ref := "pod://" + ns + "/" + p.Metadata.Name
			if c.cfg.DiscoverServices {
				observeKubeIdentity(&o, ref, "pod", p.Metadata)
			}
			ready, restarts, waiting := p.ready()
			phase := p.Status.Phase
			if waiting != "" {
				phase += "/" + waiting
			}
			o.Facts = append(o.Facts, fact(ref, "phase", phase, t2), fact(ref, "ready", strconv.FormatBool(ready), t2),
				fact(ref, "restarts", strconv.Itoa(int(restarts)), t2))
			if len(p.Spec.Containers) > 0 {
				o.Facts = append(o.Facts, fact(ref, "image", p.Spec.Containers[0].Image, t2))
			}
			if dep := rsOwner[topologyOwner(p.Metadata, "ReplicaSet", rsIDs)]; dep != "" {
				depRef := "deployment://" + ns + "/" + dep
				podDeployments[p.Metadata.Name] = depRef
				o.Relations = append(o.Relations, world.Relation{FromRef: depRef,
					Type: "owns", ToRef: ref})
			}
			if p.Spec.NodeName != "" && (nodeIDs == nil || nodeIDs[p.Spec.NodeName] != "") {
				o.Relations = append(o.Relations, world.Relation{FromRef: ref, Type: "runs_on", ToRef: "node://" + p.Spec.NodeName})
			}
		}
		if c.cfg.DiscoverServices {
			if err := c.observeServiceTopology(ctx, &o, ns, podIDs, podDeployments, now); err != nil {
				return capability.Observation{}, fmt.Errorf("service topology in %s: %w", ns, err)
			}
		}
	}
	if c.cfg.DiscoverServices {
		until := now.Add(3 * c.cfg.CollectEvery.D())
		for i := range o.Relations {
			o.Relations[i].ValidTo = &until
		}
	}
	return o, nil
}

// ---- events webhook ----

type k8sEvent struct {
	Metadata       objMeta `json:"metadata"`
	InvolvedObject struct {
		Kind, Namespace, Name, UID string
	} `json:"involvedObject"`
	Reason         string    `json:"reason"`
	Message        string    `json:"message"`
	Type           string    `json:"type"`
	Count          int       `json:"count"`
	FirstTimestamp time.Time `json:"firstTimestamp"`
	LastTimestamp  time.Time `json:"lastTimestamp"`
	EventTime      time.Time `json:"eventTime"`
}

func objectRef(kind, ns, name string) string {
	switch kind {
	case "Deployment":
		return "deployment://" + ns + "/" + name
	case "Pod":
		return "pod://" + ns + "/" + name
	case "Node":
		return "node://" + name
	case "ReplicaSet":
		return "replicaset://" + ns + "/" + name
	case "StatefulSet":
		return "statefulset://" + ns + "/" + name
	}
	return ""
}

// normalize accepts a core/v1 Event or EventList (event exporters). Events
// of namespaces outside the allowlist are dropped.
func (c *kubernetes) normalize(_ context.Context, tenantID string, _ http.Header, body []byte, now time.Time) ([]eventing.Envelope, error) {
	var evs []k8sEvent
	var probe struct {
		Kind  string     `json:"kind"`
		Items []k8sEvent `json:"items"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return nil, fmt.Errorf("kubernetes: payload: %w", err)
	}
	if probe.Kind == "EventList" || probe.Items != nil {
		evs = probe.Items
	} else {
		var e k8sEvent
		if err := json.Unmarshal(body, &e); err != nil {
			return nil, fmt.Errorf("kubernetes: event: %w", err)
		}
		evs = []k8sEvent{e}
	}
	var out []eventing.Envelope
	for _, e := range evs {
		io := e.InvolvedObject
		if io.Kind != "Node" && !c.k.ns[io.Namespace] {
			continue
		}
		subj := objectRef(io.Kind, io.Namespace, io.Name)
		if subj == "" || e.Reason == "" {
			continue
		}
		at := e.LastTimestamp
		if at.IsZero() {
			at = e.EventTime
		}
		if at.IsZero() || at.After(now.Add(5*time.Minute)) {
			at = now
		}
		sev := "normal"
		if e.Type == "Warning" {
			sev = "warning"
		}
		reason := strings.ToLower(predicateSafe(e.Reason))
		payload, _ := json.Marshal(map[string]any{"message": cpkit.Truncate(e.Message, 1000), "count": e.Count})
		out = append(out, eventing.Envelope{ID: fmt.Sprintf("k8s:%s:%d", e.Metadata.UID, max(e.Count, 1)),
			TenantID: tenantID, Source: "kubernetes", Type: "k8s." + sev + "." + reason, SubjectRef: subj,
			DedupKey: "k8s:" + subj + ":" + reason, OccurredAt: at, ObservedAt: now, Confidence: 1,
			Labels: map[string]string{"reason": cpkit.Truncate(e.Reason, 128), "kind": io.Kind}, Payload: payload})
	}
	return out, nil
}

// ---- read tools ----

func (c *kubernetes) describe(ctx context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
	var a struct {
		Kind, Namespace, Name, Container string
		IncludeHistory                   bool `json:"include_history"`
	}
	if err := json.Unmarshal(args, &a); err != nil {
		return nil, fmt.Errorf("%w: %v", domain.ErrNotDispatched, err)
	}
	if !dns1123.MatchString(a.Name) {
		return nil, fmt.Errorf("%w: invalid name", domain.ErrNotDispatched)
	}
	if a.Kind != "node" && !c.k.ns[a.Namespace] {
		return nil, fmt.Errorf("%w: namespace %q is not in the allowlist", domain.ErrNotDispatched, a.Namespace)
	}
	switch a.Kind {
	case "deployment":
		d, err := c.k.deployment(ctx, a.Namespace, a.Name)
		if err != nil {
			return nil, err
		}
		container, img := d.image(a.Container)
		if container == "" && a.Container != "" {
			return nil, fmt.Errorf("%w: container %q not found", domain.ErrNotDispatched, a.Container)
		}
		result := map[string]any{"name": d.Metadata.Name, "namespace": d.Metadata.Namespace,
			"generation": d.Metadata.Generation, "observed_generation": d.Status.ObservedGeneration, "image": img,
			"replicas": d.replicas(), "ready": d.Status.ReadyReplicas, "available": d.Status.AvailableReplicas,
			"updated": d.Status.UpdatedReplicas, "paused": d.Spec.Paused, "revision": d.Metadata.Annotations[revisionAnno],
			"conditions": d.Status.Conditions}
		if a.IncludeHistory {
			previous, err := c.k.previousImage(ctx, a.Namespace, d, container)
			if err != nil && !errors.Is(err, errNoPreviousImage) {
				return nil, err
			}
			result["container"] = container
			result["previous_image"] = previous
		}
		return json.Marshal(result)
	case "pod":
		var p k8sPod
		if err := c.k.c.Get(ctx, "/api/v1/namespaces/"+a.Namespace+"/pods/"+a.Name, nil, &p); err != nil {
			return nil, err
		}
		ready, restarts, waiting := p.ready()
		return json.Marshal(map[string]any{"name": p.Metadata.Name, "phase": p.Status.Phase, "reason": p.Status.Reason,
			"ready": ready, "restarts": restarts, "waiting": waiting, "node": p.Spec.NodeName, "containers": p.Spec.Containers})
	case "node":
		var n k8sNode
		if err := c.k.c.Get(ctx, "/api/v1/nodes/"+a.Name, nil, &n); err != nil {
			return nil, err
		}
		return json.Marshal(map[string]any{"name": n.Metadata.Name, "unschedulable": n.Spec.Unschedulable,
			"conditions": n.Status.Conditions, "kubelet": n.Status.NodeInfo.KubeletVersion})
	}
	return nil, fmt.Errorf("%w: kind must be deployment, pod or node", domain.ErrNotDispatched)
}

func (c *kubernetes) events(ctx context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
	var a struct{ Namespace, Name string }
	if err := json.Unmarshal(args, &a); err != nil || !c.k.ns[a.Namespace] || !dns1123.MatchString(a.Name) {
		return nil, fmt.Errorf("%w: an allowlisted namespace and a valid name are required", domain.ErrNotDispatched)
	}
	evs, err := listAll[k8sEvent](ctx, c.k, "/api/v1/namespaces/"+a.Namespace+"/events",
		url.Values{"fieldSelector": {"involvedObject.name=" + a.Name}}, 500)
	if err != nil {
		return nil, err
	}
	sort.Slice(evs, func(i, j int) bool { return evs[i].LastTimestamp.After(evs[j].LastTimestamp) })
	type item struct {
		Type, Reason, Message string
		Count                 int
		Last                  time.Time
	}
	out := []item{}
	for i, e := range evs {
		if i >= 50 {
			break
		}
		out = append(out, item{e.Type, e.Reason, cpkit.Truncate(e.Message, 300), e.Count, e.LastTimestamp})
	}
	return json.Marshal(map[string]any{"events": out})
}

// ---- actions ----

func parseArgs(p action.Plan, v any) error {
	if len(p.Args) == 0 {
		return nil
	}
	if err := json.Unmarshal(p.Args, v); err != nil {
		return capability.NotApplied("args: %v", err)
	}
	return nil
}

func refused(reasons ...string) action.PreflightResult {
	return action.PreflightResult{Allowed: false, Reasons: reasons}
}

// pinned checks the deployment UID and generation against the plan.
func pinned(p action.Plan, d k8sDeployment) error {
	if p.TargetUID != "" && p.TargetUID != d.Metadata.UID {
		return capability.NotApplied("deployment was recreated after approval")
	}
	if p.TargetVersion != "" && p.TargetVersion != strconv.FormatInt(d.Metadata.Generation, 10) {
		return capability.NotApplied("deployment changed: generation %d, plan pinned %s", d.Metadata.Generation, p.TargetVersion)
	}
	return nil
}

func annotated(m objMeta, key string) bool { return key != "" && m.Annotations[effectKeyAnno] == key }

func sameProviderObject(p action.Plan, m objMeta) bool {
	return p.TargetUID == "" || p.TargetUID == m.UID
}

func deploymentInspection(p action.Plan, d k8sDeployment, desired bool) action.InspectResult {
	if !sameProviderObject(p, d.Metadata) {
		return action.InspectResult{}
	}
	applied := annotated(d.Metadata, p.EffectKey)
	result := action.InspectResult{Applied: &applied}
	if applied {
		replicas := d.replicas()
		ready := desired && d.Status.ObservedGeneration >= d.Metadata.Generation &&
			d.Status.Replicas == replicas && d.Status.UpdatedReplicas == replicas && d.Status.AvailableReplicas >= replicas
		result.Ready = &ready
	}
	return result
}

type k8sRollback struct{ c *kubernetes }

func (r *k8sRollback) Descriptor() action.Descriptor {
	return action.Descriptor{Name: "deployment.rollback", Version: "1", ResourceKinds: []string{"deployment"}, Risk: domain.RiskR2,
		Description:     "Roll a Deployment back to the image of its previous revision (or to_image).",
		InputSchema:     json.RawMessage(`{"type":"object","properties":{"to_image":{"type":"string"},"container":{"type":"string"}},"additionalProperties":false}`),
		IdempotencyMode: action.IdemQueryBeforeRetry, SupportsDryRun: true, SupportsRollback: true,
		// Undoing a rollback is another rollback: a new action with its own
		// preflight, approval and ledger entry, never a reuse of this one.
		Compensation:  "deployment.rollback",
		RequiredFacts: []string{"image", "generation"}, VersionFact: "generation", BlastRadius: "single_deployment",
		Timeout: time.Minute}
}

type rollbackArgs struct {
	ToImage   string `json:"to_image"`
	Container string `json:"container"`
}

var errNoPreviousImage = errors.New("no previous revision")

// previousImage finds the image of the newest older revision.
func (k *kube) previousImage(ctx context.Context, ns string, d k8sDeployment, container string) (string, error) {
	cur, _ := strconv.Atoi(d.Metadata.Annotations[revisionAnno])
	rss, err := listAll[k8sReplicaSet](ctx, k, "/apis/apps/v1/namespaces/"+ns+"/replicasets", nil, 10000)
	if err != nil {
		return "", err
	}
	best, bestRev := "", 0
	for _, rs := range rss {
		owned := false
		for _, o := range rs.Metadata.OwnerReferences {
			owned = owned || (o.Controller && o.Kind == "Deployment" && o.UID != "" && o.UID == d.Metadata.UID)
		}
		rev, _ := strconv.Atoi(rs.Metadata.Annotations[revisionAnno])
		if !owned || rs.Metadata.DeletionTimestamp != nil || rev >= cur || rev <= bestRev {
			continue
		}
		for _, c := range rs.Spec.Template.Spec.Containers {
			if container == "" || c.Name == container {
				best, bestRev = c.Image, rev
				break
			}
		}
	}
	if best == "" {
		return "", fmt.Errorf("%w of %s/%s", errNoPreviousImage, ns, d.Metadata.Name)
	}
	return best, nil
}

type rollbackTarget struct {
	namespace, name    string
	deployment         k8sDeployment
	container, image   string
	resolvedEffectHash string
}

func (r *k8sRollback) resolve(ctx context.Context, p action.Plan) (rollbackTarget, error) {
	ns, name, err := r.c.k.nsName(p.TargetRef, "deployment")
	if err != nil {
		return rollbackTarget{}, capability.NotApplied("%v", err)
	}
	var args rollbackArgs
	if err := parseArgs(p, &args); err != nil {
		return rollbackTarget{}, err
	}
	d, err := r.c.k.deployment(ctx, ns, name)
	if err != nil {
		return rollbackTarget{}, err
	}
	cname, current := d.image(args.Container)
	if cname == "" {
		return rollbackTarget{}, capability.NotApplied("container %q not found", args.Container)
	}
	target := rollbackTarget{namespace: ns, name: name, deployment: d, container: cname, image: args.ToImage}
	if target.image == "" {
		target.image, err = r.c.k.previousImage(ctx, ns, d, cname)
		if err != nil {
			return rollbackTarget{}, capability.NotApplied("%v", err)
		}
		target.resolvedEffectHash = cpkit.MustHash(rollbackArgs{Container: cname, ToImage: target.image})
	}
	if target.image == current {
		return rollbackTarget{}, capability.NotApplied("deployment already runs %s", current)
	}
	return target, nil
}

func (r *k8sRollback) Preflight(ctx context.Context, p action.Plan) (action.PreflightResult, error) {
	target, err := r.resolve(ctx, p)
	if err != nil {
		return refused(err.Error()), nil
	}
	d, cname, to := target.deployment, target.container, target.image
	if d.Spec.Paused {
		return refused("deployment rollout is paused"), nil
	}
	_, from := d.image(cname)
	prov := action.PreviewLocalComputed
	if r.c.k.dryRun {
		prov = action.PreviewServerDryRun
	}
	return action.PreflightResult{
		Allowed:            true,
		ResolvedEffectHash: target.resolvedEffectHash,
		TargetVersion:      strconv.FormatInt(d.Metadata.Generation, 10),
		EvidenceRefs: []string{p.TargetRef + "#revision=" +
			d.Metadata.Annotations[revisionAnno] + "&to=" + to},
		Preview: &action.ChangePreview{
			Provenance: prov,
			Diffs: []action.FieldDiff{
				{Field: "spec.template.spec.containers[" + cname + "].image", Before: from, After: to},
			},
			EstimatedImpact:      fmt.Sprintf("rolling update across %d replica(s)", d.replicas()),
			RollbackPrerequisite: "separate approved deployment.rollback intent against new generation; schema/data changes are not undone automatically",
			IrreversibleRisk:     "in-flight connections on terminating pods drain during rollout",
		},
	}, nil
}

func (r *k8sRollback) Execute(ctx context.Context, p action.Plan, key string) (json.RawMessage, error) {
	target, err := r.resolve(ctx, p)
	if err != nil {
		return nil, capability.BeforeWrite(err)
	}
	if target.resolvedEffectHash != p.ResolvedEffectHash {
		return nil, capability.NotApplied("rollback image differs from the approved history; request a new preflight")
	}
	d, cname, to := target.deployment, target.container, target.image
	if err := pinned(p, d); err != nil {
		return nil, err
	}
	if d.Spec.Paused {
		return nil, capability.NotApplied("deployment rollout is paused")
	}
	_, from := d.image(cname)
	index := 0
	for i, container := range d.Spec.Template.Spec.Containers {
		if container.Name == cname {
			index = i
			break
		}
	}
	patch := patchOperation{Op: "replace", Path: fmt.Sprintf("/spec/template/spec/containers/%d/image", index), Value: to}
	var out k8sDeployment
	if err := r.c.k.patchDeployment(ctx, target.namespace, target.name, d.Metadata, key, patch, &out); err != nil {
		return nil, err
	}
	return r.c.k.actionResult(map[string]any{"from_image": from, "to_image": to, "container": cname, "generation": out.Metadata.Generation})
}

func (r *k8sRollback) Inspect(ctx context.Context, p action.Plan) (action.InspectResult, error) {
	ns, name, err := r.c.k.nsName(p.TargetRef, "deployment")
	if err != nil {
		return action.InspectResult{}, err
	}
	d, err := r.c.k.deployment(ctx, ns, name)
	if err != nil {
		return action.InspectResult{}, err
	}
	var args rollbackArgs
	if err := parseArgs(p, &args); err != nil {
		return action.InspectResult{}, err
	}
	container, image := d.image(args.Container)
	desired := image != "" && image == args.ToImage
	if args.ToImage == "" {
		generation, err := strconv.ParseInt(p.TargetVersion, 10, 64)
		desired = err == nil && d.Metadata.Generation == generation+1
		if p.ResolvedEffectHash != "" {
			desired = desired && cpkit.MustHash(rollbackArgs{Container: container, ToImage: image}) == p.ResolvedEffectHash
		}
	}
	result := deploymentInspection(p, d, desired)
	result.Detail, _ = json.Marshal(map[string]any{"generation": d.Metadata.Generation, "observed_generation": d.Status.ObservedGeneration})
	return result, nil
}

type k8sScale struct{ c *kubernetes }

func (s *k8sScale) Descriptor() action.Descriptor {
	return action.Descriptor{Name: "deployment.scale", Version: "1", ResourceKinds: []string{"deployment"}, Risk: domain.RiskR1,
		Description:     "Set a Deployment's replicas (bounded: never to 0, at most max_scale_factor per step).",
		InputSchema:     json.RawMessage(`{"type":"object","properties":{"replicas":{"type":"integer","minimum":1}},"required":["replicas"],"additionalProperties":false}`),
		IdempotencyMode: action.IdemQueryBeforeRetry, SupportsDryRun: true, SupportsRollback: true, Compensation: "deployment.scale",
		RequiredFacts: []string{"replicas"}, VersionFact: "generation", BlastRadius: "single_deployment", Timeout: 30 * time.Second}
}

func (s *k8sScale) check(ctx context.Context, p action.Plan) (string, string, k8sDeployment, int, error) {
	if _, managed := s.c.managedScaleTargets[p.TargetRef]; managed {
		return "", "", k8sDeployment{}, 0, capability.NotApplied("target requires its managed scaling action")
	}
	ns, name, err := s.c.k.nsName(p.TargetRef, "deployment")
	if err != nil {
		return "", "", k8sDeployment{}, 0, capability.NotApplied("%v", err)
	}
	var a struct {
		Replicas *int `json:"replicas"`
	}
	if err := parseArgs(p, &a); err != nil {
		return "", "", k8sDeployment{}, 0, err
	}
	if a.Replicas == nil || *a.Replicas < 1 || *a.Replicas > s.c.cfg.MaxReplicas {
		return "", "", k8sDeployment{}, 0, capability.NotApplied("replicas must be within [1, %d]", s.c.cfg.MaxReplicas)
	}
	d, err := s.c.k.deployment(ctx, ns, name)
	if err != nil {
		return "", "", d, 0, err
	}
	if err := pinned(p, d); err != nil {
		return "", "", d, 0, err
	}
	if p.CompensatesID != "" && !canRestoreScale(p, d, *a.Replicas) {
		return "", "", d, 0, capability.NotApplied("deployment no longer matches the scale being compensated")
	}
	if int(d.replicas()) == *a.Replicas {
		return "", "", d, 0, capability.NotApplied("deployment already has %d replicas", *a.Replicas)
	}
	cur, want := float64(max(d.replicas(), 1)), float64(*a.Replicas)
	if want > cur*s.c.cfg.MaxScaleFactor || want < cur/s.c.cfg.MaxScaleFactor {
		return "", "", d, 0, capability.NotApplied("scaling %d -> %d exceeds the factor %.1f per step", int(cur), *a.Replicas, s.c.cfg.MaxScaleFactor)
	}
	return ns, name, d, *a.Replicas, nil
}

func (s *k8sScale) Preflight(ctx context.Context, p action.Plan) (action.PreflightResult, error) {
	_, _, d, want, err := s.check(ctx, p)
	if err != nil {
		return refused(err.Error()), nil
	}
	prov := action.PreviewLocalComputed
	if s.c.k.dryRun {
		prov = action.PreviewServerDryRun
	}
	return action.PreflightResult{
		Allowed:       true,
		TargetVersion: strconv.FormatInt(d.Metadata.Generation, 10),
		Preview: &action.ChangePreview{
			Provenance: prov,
			Diffs: []action.FieldDiff{
				{Field: "spec.replicas", Before: strconv.Itoa(int(d.replicas())), After: strconv.Itoa(want)},
			},
			EstimatedImpact:      fmt.Sprintf("adjust replicas from %d to %d", d.replicas(), want),
			RollbackPrerequisite: "separate approved deployment.scale intent against matching scale receipt and UID",
		},
	}, nil
}

func (s *k8sScale) Execute(ctx context.Context, p action.Plan, key string) (json.RawMessage, error) {
	ns, name, d, n, err := s.check(ctx, p)
	if err != nil {
		return nil, capability.BeforeWrite(err)
	}
	return s.c.k.writeScale(ctx, ns, name, d, n, key, 0, 0)
}
func (k *kube) writeScale(ctx context.Context, ns, name string, d k8sDeployment, n int, key string, issued int64, baseline float64) (json.RawMessage, error) {
	receipt := scaleReceipt{IssuedAt: issued, Baseline: baseline, EffectKey: key, UID: d.Metadata.UID, Generation: d.Metadata.Generation,
		ResourceVersion: d.Metadata.ResourceVersion, Before: int(d.replicas()), After: n}
	stamp, err := json.Marshal(receipt)
	if err != nil {
		return nil, capability.BeforeWrite(err)
	}
	patch := patchOperation{Op: "add", Path: "/spec/replicas", Value: n}
	annotation := patchOperation{Op: "add", Path: "/metadata/annotations/" + strings.ReplaceAll(scaleReceiptAnnotation, "/", "~1"), Value: string(stamp)}
	var written k8sDeployment
	if err := k.patchDeployment(ctx, ns, name, d.Metadata, key, patch, &written, annotation); err != nil {
		return nil, err
	}
	if live, ok := liveScaleReceipt(written); !k.dryRun && (!ok || live != receipt) {
		return nil, errors.New("deployment response did not confirm the scale receipt")
	}
	return k.actionResult(map[string]any{"from": receipt.Before, "to": n, "scale_receipt": receipt})
}

func (s *k8sScale) Inspect(ctx context.Context, p action.Plan) (action.InspectResult, error) {
	ns, name, err := s.c.k.nsName(p.TargetRef, "deployment")
	if err != nil {
		return action.InspectResult{}, err
	}
	d, err := s.c.k.deployment(ctx, ns, name)
	if err != nil {
		return action.InspectResult{}, err
	}
	return inspectScaleReceipt(p, d)
}
func inspectScaleReceipt(p action.Plan, d k8sDeployment) (action.InspectResult, error) {
	result, err := inspectScale(p, d)
	if err == nil && result.Applied != nil && *result.Applied {
		if receipt, ok := liveScaleReceipt(d); ok && receipt.EffectKey == p.EffectKey {
			result.Detail, _ = json.Marshal(scaleEvidence{Receipt: receipt})
		}
	}
	return result, err
}

func inspectScale(p action.Plan, d k8sDeployment) (action.InspectResult, error) {
	var args struct{ Replicas int32 }
	if err := parseArgs(p, &args); err != nil {
		return action.InspectResult{}, err
	}
	return deploymentInspection(p, d, args.Replicas > 0 && args.Replicas == d.replicas()), nil
}

func nodeName(ref string) (string, error) {
	name, ok := strings.CutPrefix(ref, "node://")
	if !ok || !dns1123.MatchString(name) {
		return "", fmt.Errorf("target %q must be node://<name>", ref)
	}
	return name, nil
}

type nodeCordon struct{ c *kubernetes }

func (n *nodeCordon) Descriptor() action.Descriptor {
	return action.Descriptor{Name: "node.cordon", Version: "2", ResourceKinds: []string{"node"}, Risk: domain.RiskR2,
		Description:     "Mark a node unschedulable (new pods avoid it; running pods stay).",
		InputSchema:     json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`),
		IdempotencyMode: action.IdemQueryBeforeRetry, SupportsDryRun: true, SupportsRollback: true,
		RequiredFacts: []string{"ready"}, VersionFact: "resource_version", BlastRadius: "single_node", Timeout: 30 * time.Second}
}

func (n *nodeCordon) node(ctx context.Context, ref string) (string, k8sNode, error) {
	name, err := nodeName(ref)
	if err != nil {
		return "", k8sNode{}, capability.NotApplied("%v", err)
	}
	var node k8sNode
	err = n.c.k.c.Get(ctx, "/api/v1/nodes/"+name, nil, &node)
	return name, node, err
}

func (n *nodeCordon) check(ctx context.Context, p action.Plan) (string, k8sNode, error) {
	name, node, err := n.node(ctx, p.TargetRef)
	if err != nil {
		return "", node, capability.BeforeWrite(err)
	}
	m := node.Metadata
	if m.UID == "" || !sameProviderObject(p, m) || m.ResourceVersion == "" || (p.TargetVersion != "" && p.TargetVersion != m.ResourceVersion) {
		return "", node, capability.NotApplied("node identity or resource version changed or is unavailable")
	}
	if node.Spec.Unschedulable {
		return "", node, capability.NotApplied("node is already cordoned")
	}
	return name, node, nil
}

func (n *nodeCordon) Preflight(ctx context.Context, p action.Plan) (action.PreflightResult, error) {
	_, node, err := n.check(ctx, p)
	if err != nil {
		return refused(err.Error()), nil
	}
	return action.PreflightResult{Allowed: true, TargetVersion: node.Metadata.ResourceVersion}, nil
}

func (n *nodeCordon) Execute(ctx context.Context, p action.Plan, key string) (json.RawMessage, error) {
	if p.TargetUID == "" || p.TargetVersion == "" {
		return nil, capability.NotApplied("node UID and resource version are required")
	}
	name, node, err := n.check(ctx, p)
	if err != nil {
		return nil, err
	}
	patch := patchOperation{Op: "add", Path: "/spec/unschedulable", Value: true}
	if err := n.c.k.patchConditionally(ctx, "/api/v1/nodes/"+name, node.Metadata, key, patch, nil); err != nil {
		return nil, err
	}
	return n.c.k.actionResult(map[string]any{"node": name, "unschedulable": true})
}

func (n *nodeCordon) Inspect(ctx context.Context, p action.Plan) (action.InspectResult, error) {
	_, node, err := n.node(ctx, p.TargetRef)
	if err != nil {
		return action.InspectResult{}, err
	}
	if !sameProviderObject(p, node.Metadata) {
		return action.InspectResult{}, nil
	}
	applied := node.Spec.Unschedulable && annotated(node.Metadata, p.EffectKey)
	return action.InspectResult{Applied: &applied}, nil
}

type nodeDrain struct{ c *kubernetes }

func (n *nodeDrain) Descriptor() action.Descriptor {
	return action.Descriptor{Name: "node.drain", Version: "1", ResourceKinds: []string{"node"}, Risk: domain.RiskR2,
		Description:     "Evict the pods of a cordoned node through the Eviction API (PodDisruptionBudgets apply; DaemonSet and mirror pods stay).",
		InputSchema:     json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`),
		IdempotencyMode: action.IdemQueryBeforeRetry, SupportsDryRun: true,
		RequiredFacts: []string{"unschedulable"}, BlastRadius: "single_node", Timeout: 5 * time.Minute}
}

func (n *nodeDrain) evictable(ctx context.Context, node string) ([]k8sPod, error) {
	pods, err := listAll[k8sPod](ctx, n.c.k, "/api/v1/pods", url.Values{"fieldSelector": {"spec.nodeName=" + node}}, 1000)
	if err != nil {
		return nil, err
	}
	if len(pods) == 1000 {
		return nil, errors.New("node pod inventory reached its safety limit")
	}
	var out []k8sPod
	for _, p := range pods {
		kind, _ := p.owner()
		if kind == "DaemonSet" || p.Metadata.Annotations["kubernetes.io/config.mirror"] != "" ||
			p.Status.Phase == "Succeeded" || p.Status.Phase == "Failed" {
			continue
		}
		out = append(out, p)
	}
	return out, nil
}

func (n *nodeDrain) Preflight(ctx context.Context, p action.Plan) (action.PreflightResult, error) {
	_, node, err := (&nodeCordon{n.c}).node(ctx, p.TargetRef)
	if err != nil {
		return refused(err.Error()), nil
	}
	if !sameProviderObject(p, node.Metadata) || !node.Spec.Unschedulable {
		return refused("cordon the node first (node.cordon)"), nil
	}
	pods, err := n.evictable(ctx, node.Metadata.Name)
	if err != nil {
		return refused(err.Error()), nil
	}
	for _, pod := range pods {
		if !n.c.k.ns[pod.Metadata.Namespace] {
			return refused(fmt.Sprintf("pod %s/%s is in a namespace outside the allowlist", pod.Metadata.Namespace, pod.Metadata.Name)), nil
		}
	}
	return action.PreflightResult{Allowed: true, EvidenceRefs: []string{fmt.Sprintf("%s#pods=%d", p.TargetRef, len(pods))}}, nil
}

// Execute evicts every evictable pod. A partial drain (PDB refusal or an
// error midway) is returned as an error that is not ErrNotApplied: some
// pods moved, so the result is unknown and goes to a human.
func (n *nodeDrain) Execute(ctx context.Context, p action.Plan, key string) (json.RawMessage, error) {
	nodes := &nodeCordon{n.c}
	name, node, err := nodes.node(ctx, p.TargetRef)
	if err != nil {
		return nil, capability.BeforeWrite(err)
	}
	if !sameProviderObject(p, node.Metadata) || node.Metadata.UID == "" || !node.Spec.Unschedulable {
		return nil, capability.NotApplied("node %s is not cordoned", name)
	}
	pods, err := n.evictable(ctx, name)
	if err != nil {
		return nil, capability.BeforeWrite(err)
	}
	evicted, blocked := 0, []string{}
	for _, pod := range pods {
		if !n.c.k.ns[pod.Metadata.Namespace] {
			return nil, capability.NotApplied("pod %s/%s is outside the namespace allowlist", pod.Metadata.Namespace, pod.Metadata.Name)
		}
		if pod.Metadata.UID == "" {
			return nil, capability.NotApplied("pod %s/%s did not report its UID", pod.Metadata.Namespace, pod.Metadata.Name)
		}
	}
	for _, pod := range pods {
		_, current, err := nodes.node(ctx, p.TargetRef)
		if err == nil && (node.Metadata.UID != current.Metadata.UID || !current.Spec.Unschedulable) {
			err = errors.New("node was replaced or uncordoned during drain")
		}
		if err != nil {
			if evicted == 0 {
				return nil, capability.BeforeWrite(err)
			}
			return nil, fmt.Errorf("drain stopped after %d evictions: %w", evicted, err)
		}
		options := map[string]any{"preconditions": map[string]string{"uid": pod.Metadata.UID}}
		body := map[string]any{"apiVersion": "policy/v1", "kind": "Eviction",
			"metadata": map[string]string{"name": pod.Metadata.Name, "namespace": pod.Metadata.Namespace}, "deleteOptions": options}
		if n.c.k.dryRun {
			options["dryRun"] = []string{"All"}
		}
		err = n.c.k.c.Do(ctx, capability.Request{Method: http.MethodPost,
			Path: "/api/v1/namespaces/" + pod.Metadata.Namespace + "/pods/" + pod.Metadata.Name + "/eviction", Body: body}, nil)
		switch {
		case err == nil, capability.IsStatus(err, http.StatusNotFound):
			evicted++
		case capability.IsStatus(err, http.StatusTooManyRequests):
			blocked = append(blocked, pod.Metadata.Namespace+"/"+pod.Metadata.Name)
		default:
			if evicted == 0 {
				return nil, capability.ActionError(err)
			}
			return nil, fmt.Errorf("drain stopped after %d evictions: %w", evicted, err)
		}
	}
	if len(blocked) > 0 {
		if evicted == 0 {
			return nil, capability.NotApplied("every eviction was refused by a PodDisruptionBudget: %s", strings.Join(blocked, ", "))
		}
		return nil, fmt.Errorf("partial drain: %d evicted, %d blocked by PodDisruptionBudgets (%s)", evicted, len(blocked),
			strings.Join(blocked, ", "))
	}
	return n.c.k.actionResult(map[string]any{"node": name, "evicted": evicted})
}

func (n *nodeDrain) Inspect(ctx context.Context, p action.Plan) (action.InspectResult, error) {
	name, node, err := (&nodeCordon{n.c}).node(ctx, p.TargetRef)
	if err != nil {
		return action.InspectResult{}, err
	}
	if !sameProviderObject(p, node.Metadata) || !node.Spec.Unschedulable {
		return action.InspectResult{}, nil
	}
	pods, err := n.evictable(ctx, name)
	if err != nil {
		return action.InspectResult{}, err
	}
	applied := len(pods) == 0
	det, _ := json.Marshal(map[string]any{"remaining_pods": len(pods)})
	return action.InspectResult{Applied: &applied, Detail: det}, nil
}
