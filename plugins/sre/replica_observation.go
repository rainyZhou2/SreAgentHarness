package sre

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go-sre-harness/internal/cpkit"
	inv "go-sre-harness/internal/inventory"
	"go-sre-harness/internal/quota"
)

func podSetHash(pods []v1.Pod) string {
	ids := make([]string, len(pods))
	for j := range pods {
		ids[j] = string(pods[j].UID)
	}
	slices.Sort(ids)
	return cpkit.MustHash(ids)
}

func (a *servingScale) deploymentPods(ctx context.Context, pods []v1.Pod, ns, name, uid string) ([]v1.Pod, error) {
	sets, err := inventory[k8sReplicaSet](ctx, a.i.k, "/apis/apps/v1/namespaces/"+ns+"/replicasets", 2000)
	if err != nil {
		return nil, err
	}
	owner := map[string]string{name: uid}
	owned := map[string]string{}
	for _, rs := range sets {
		m := rs.Metadata
		if m.Namespace == ns && m.UID != "" && m.DeletionTimestamp == nil && topologyOwner(m, "Deployment", owner) == name {
			owned[m.Name] = m.UID
		}
	}
	var selected []v1.Pod
	for j := range pods {
		p := &pods[j]
		if p.Namespace != ns || p.DeletionTimestamp != nil || p.UID == "" || p.Status.Phase == v1.PodFailed || p.Status.Phase == v1.PodSucceeded {
			continue
		}
		ref := metav1.GetControllerOf(p)
		if ref != nil && ref.Kind == "ReplicaSet" && ref.UID != "" && owned[ref.Name] == string(ref.UID) {
			selected = append(selected, *p)
		}
	}
	return selected, nil
}

func (a *servingScale) collectReplicaRollout(ctx context.Context, ns, name string, receipt scaleReceipt) *ReplicaRolloutReport {
	if receipt.After <= receipt.Before || a.i == nil || a.i.k == nil {
		return nil
	}
	now := time.Now().UTC().Truncate(time.Second)
	evaluate := func(pods []v1.Pod, obs map[string]ReplicaPodObservation) *ReplicaRolloutReport {
		r := EvaluateReplicaRollout(pods, "", receipt, obs, now, 3*time.Minute)
		return &r
	}
	if receipt.PodSetHash == "" || receipt.ClusterUID == "" || receipt.IssuedAt <= 0 || receipt.PerReplica <= 0 {
		return evaluate(nil, nil)
	}
	all, err := inventory[v1.Pod](ctx, a.i.k, "/api/v1/namespaces/"+ns+"/pods", 2000)
	if err != nil {
		return evaluate(nil, nil)
	}
	owned, err := a.deploymentPods(ctx, all, ns, name, receipt.UID)
	if err != nil {
		return evaluate(nil, nil)
	}
	var prior, added []v1.Pod
	for _, p := range owned {
		if p.CreationTimestamp.Unix() < receipt.IssuedAt {
			prior = append(prior, p)
		} else {
			added = append(added, p)
		}
	}
	if len(prior) != receipt.Before || podSetHash(prior) != receipt.PodSetHash {
		return evaluate(nil, nil)
	}
	service := a.i.byRef[a.i.pools["deployment://"+ns+"/"+name]]
	metric := service.metric("replica_lifecycle")
	access := a.i.inventory
	indexed := access != nil && access.mode == inventoryEnforce
	if metric == "" && !indexed || a.i.p.c == nil || len(added) == 0 {
		return evaluate(added, nil)
	}
	var nodes []v1.Node
	var view inv.View
	if indexed {
		var ns metav1.PartialObjectMetadata
		if receipt.ClusterUID != access.reader.ClusterUID || a.i.k.c.Get(ctx, "/api/v1/namespaces/kube-system", nil, &ns) != nil || string(ns.UID) != receipt.ClusterUID {
			return evaluate(added, nil)
		}
		view, _, err = access.reader.Store.Current(ctx, receipt.ClusterUID)
		nodes = view.Nodes
	} else {
		nodes, err = inventory[v1.Node](ctx, a.i.k, "/api/v1/nodes", inv.MaxNodes)
	}
	if err != nil {
		return evaluate(added, nil)
	}
	identities := make(map[string]string, len(nodes))
	for _, n := range nodes {
		identities[n.Name] = string(n.UID)
	}
	bindings := a.i.p.replicaBindings(ctx, ns, receipt, identities, now)
	var fields map[replicaKey]lifecycleFields
	if metric != "" {
		fields = a.i.p.replicaFields(ctx, metric, ns, a.pool, receipt, now)
	}
	observations := map[string]ReplicaPodObservation{}
	for _, pod := range added {
		for _, c := range pod.Status.ContainerStatuses {
			if c.ContainerID == "" || c.State.Running == nil || c.State.Running.StartedAt.IsZero() {
				continue
			}
			key := replicaKey{string(pod.UID), c.ContainerID}
			b := bindings[key]
			if b.node != pod.Spec.NodeName || b.name != pod.Name || int64(len(b.ids)) != receipt.PerReplica {
				continue
			}
			if _, dup := observations[pod.Name]; dup {
				delete(observations, pod.Name)
				break
			}
			obs := fields[key].observation(c.State.Running.StartedAt.Time, now)
			obs.Prefill, obs.ContainerID = a.pool == "prefill", c.ContainerID
			for id := range b.ids {
				obs.GPUUUIDs = append(obs.GPUUUIDs, id)
			}
			slices.Sort(obs.GPUUUIDs)
			observations[pod.Name] = obs
		}
	}
	report := evaluate(added, observations)
	if !indexed || report.AddedObserved != report.AddedExpected {
		return report
	}
	var proof []quota.Binding
	for _, rep := range report.Replicas {
		if view.Occupied[rep.NodeName].GPUs[v1.ResourceName(receipt.Device)][rep.PodUID] != receipt.PerReplica {
			return report
		}
		b := bindings[replicaKey{rep.PodUID, rep.ContainerID}]
		if int64(len(b.ids)) != receipt.PerReplica {
			return report
		}
		for _, id := range rep.GPUUUIDs {
			proof = append(proof, b.ids[id])
		}
	}
	report.bindings = proof
	return report
}

type replicaKey struct{ pod, container string }
type replicaBinding struct {
	node, name string
	ids        map[string]quota.Binding
}

func (p promAPI) replicaBindings(ctx context.Context, ns string, r scaleReceipt, nodes map[string]string, now time.Time) map[replicaKey]replicaBinding {
	q := fmt.Sprintf(`timestamp(DCGM_FI_DEV_GPU_UTIL{cluster_uid=%q,namespace=%q})`, r.ClusterUID, ns)
	m, err := p.instantResult(ctx, q, now)
	if err != nil || len(m.Warnings) != 0 || m.Data.ResultType != "vector" {
		return nil
	}
	out := map[replicaKey]replicaBinding{}
	seen := map[string]replicaKey{}
	var devices []deviceRecord
	for _, row := range m.Data.Result {
		l := row.Metric
		key := replicaKey{l["pod_uid"], l["container_id"]}
		if key.pod == "" || key.container == "" || l["namespace"] != ns || l["cluster_uid"] != r.ClusterUID {
			continue
		}
		host, err := gpuHost(l)
		if err != nil || nodes[host] != l["node_uid"] {
			return nil
		}
		at, err := deviceSampleAt(row.Value, now)
		if err != nil || at.Unix() < r.IssuedAt {
			return nil
		}
		d, err := parseDevice(l)
		if err != nil || d.Health != "healthy" || d.Allocation != "allocated" {
			return nil
		}
		devices = append(devices, d)
		id, device := d.identity()
		if device != r.Device {
			continue
		}
		if prev, ok := seen[id]; ok && prev != key {
			return nil
		}
		seen[id] = key
		b := out[key]
		if b.ids == nil {
			b = replicaBinding{host, l["pod"], map[string]quota.Binding{}}
		}
		if b.name != l["pod"] || b.node != host {
			return nil
		}
		if old, ok := b.ids[id]; ok && old.ObservedAt.Before(at) {
			at = old.ObservedAt
		}
		b.ids[id] = quota.Binding{Cluster: r.ClusterUID, Device: device, TargetUID: r.UID, Generation: strconv.FormatInt(r.Generation+1, 10), PodUID: key.pod, NodeUID: d.NodeUID, Instance: id, Parent: d.UUID, Layout: d.Layout, ObservedAt: at}
		out[key] = b
	}
	if _, err := indexDevices(devices); err != nil {
		return nil
	}
	return out
}

type lifecycleFields map[string]float64

func (p promAPI) replicaFields(ctx context.Context, metric, ns, pool string, r scaleReceipt, now time.Time) map[replicaKey]lifecycleFields {
	sel := fmt.Sprintf(`%s{cluster_uid=%q,namespace=%q,deployment_uid=%q,pool=%q}`, metric, r.ClusterUID, ns, r.UID, pool)
	expr := fmt.Sprintf("%[1]s and (timestamp(%[1]s) >= time() - %[2]d) and (timestamp(%[1]s) <= time())", sel, inferenceFreshness/time.Second)
	m, err := p.instantResult(ctx, expr, now)
	if err != nil || len(m.Warnings) != 0 || m.Data.ResultType != "vector" {
		return nil
	}
	out := map[replicaKey]lifecycleFields{}
	for _, row := range m.Data.Result {
		l := row.Metric
		key := replicaKey{l["pod_uid"], l["container_id"]}
		field := l["field"]
		if key.pod == "" || key.container == "" || strings.TrimSpace(field) == "" || l["namespace"] != ns || l["cluster_uid"] != r.ClusterUID || l["deployment_uid"] != r.UID || l["pool"] != pool {
			return nil
		}
		s, err := sampleOf(row.Value)
		if err != nil || !s.T.Equal(now) || math.IsNaN(s.V) || math.IsInf(s.V, 0) || s.V < 0 {
			return nil
		}
		if out[key] == nil {
			out[key] = lifecycleFields{}
		}
		if _, dup := out[key][field]; dup {
			return nil
		}
		out[key][field] = s.V
	}
	return out
}

func (f lifecycleFields) observation(start, now time.Time) ReplicaPodObservation {
	at := func(field string) *time.Time {
		v, ok := f[field]
		if !ok || v > float64(now.Unix()) || v < float64(start.Unix()) {
			return nil
		}
		t := time.UnixMilli(int64(v * 1000)).UTC()
		return &t
	}
	o := ReplicaPodObservation{ModelLoadedAt: at("model_loaded_at"), ModelProbedAt: at("model_probed_at"), FirstResponseAt: at("first_response_at"), FirstKVHandoffAt: at("first_kv_handoff_at"), StableAt: at("stable_at")}
	routed, rok := f["routed_requests"]
	served, sok := f["served_requests"]
	timeouts, tok := f["timed_out_requests"]
	if rok && sok && tok && validSampleCount(routed) && validSampleCount(served) && validSampleCount(timeouts) && served+timeouts <= routed {
		o.RoutedRequests, o.ServedRequests, o.TimedOut = routed, served, timeouts > 0
		o.TrafficFrom, o.TrafficThrough = at("traffic_from"), at("traffic_through")
	}
	return o
}
