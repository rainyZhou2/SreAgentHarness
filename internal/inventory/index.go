package inventory

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	v1 "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go-sre-harness/internal/placement"
)

const (
	MaxNodes = 10000
	MaxPods  = 100000
)

type object struct {
	uid, version, node string
	requests           v1.ResourceList
}

// A single ordered collection stream owns an Index. Readers only see detached views.
type Index struct {
	nodes      map[string]v1.Node
	pods       map[string]object
	identities map[string]string
	occupied   map[string]placement.Occupancy
	invalid    bool
}

func NewIndex() *Index {
	return &Index{nodes: map[string]v1.Node{}, pods: map[string]object{}, identities: map[string]string{}, occupied: map[string]placement.Occupancy{}}
}

func (i *Index) reject() error {
	i.invalid = true
	return fmt.Errorf("%w: ambiguous inventory event or collection limit exceeded", ErrIncomplete)
}

func (i *Index) accepts(kind, key, uid, version, oldUID, oldVersion string) bool {
	if i.invalid || uid == "" || version == "" || key == "" {
		return false
	}
	switch kind {
	case "ADDED":
		if oldUID != "" || i.identities[uid] != "" {
			return false
		}
		i.identities[uid] = key
	case "MODIFIED", "DELETED":
		if oldUID != uid || i.identities[uid] != key || kind == "MODIFIED" && oldVersion == version {
			return false
		}
		if kind == "DELETED" {
			delete(i.identities, uid)
		}
	default:
		return false
	}
	return true
}

func (i *Index) Node(kind string, n *v1.Node) error {
	old := i.nodes[n.Name]
	if kind == "ADDED" && len(i.nodes) >= MaxNodes || !i.accepts(kind, n.Name, string(n.UID), n.ResourceVersion, string(old.UID), old.ResourceVersion) {
		return i.reject()
	}
	if kind == "DELETED" {
		delete(i.nodes, n.Name)
		return nil
	}
	node := v1.Node{ObjectMeta: meta.ObjectMeta{UID: n.UID, Name: n.Name, Generation: n.Generation, ResourceVersion: n.ResourceVersion, DeletionTimestamp: n.DeletionTimestamp, Labels: n.Labels}}
	node.Spec.Taints = n.Spec.Taints
	node.Spec.Unschedulable = n.Spec.Unschedulable
	node.Status.Allocatable = n.Status.Allocatable
	for _, c := range n.Status.Conditions {
		if c.Type == v1.NodeReady {
			node.Status.Conditions = append(node.Status.Conditions, v1.NodeCondition{Type: c.Type, Status: c.Status})
		}
	}
	i.nodes[n.Name] = *node.DeepCopy()
	return nil
}

func (i *Index) Pod(kind string, p *v1.Pod) error {
	key := p.Namespace + "/" + p.Name
	old := i.pods[key]
	if p.Name == "" || p.Namespace == "" || kind == "ADDED" && len(i.pods) >= MaxPods || !i.accepts(kind, key, string(p.UID), p.ResourceVersion, old.uid, old.version) {
		return i.reject()
	}
	if old.requests != nil {
		i.apply(old, false)
	}
	if kind == "DELETED" {
		delete(i.pods, key)
		return nil
	}
	node, used := placement.PodRequests(p)
	o := object{string(p.UID), p.ResourceVersion, node, used}
	for name, q := range used {
		if q.Sign() < 0 {
			return i.reject()
		}
		if placement.IsGPU(name) {
			if _, ok := q.AsInt64(); !ok {
				return i.reject()
			}
		}
	}
	i.pods[key] = o
	if used != nil {
		i.apply(o, true)
	}
	return nil
}

func (i *Index) apply(p object, add bool) {
	occ := i.occupied[p.node]
	if occ.Resources == nil {
		occ.Resources = v1.ResourceList{}
		occ.GPUs = map[v1.ResourceName]map[string]int64{}
	}
	for name, q := range p.requests {
		if q.IsZero() {
			continue
		}
		total := occ.Resources[name]
		if add {
			total.Add(q)
		} else {
			total.Sub(q)
		}
		if total.IsZero() {
			delete(occ.Resources, name)
		} else {
			occ.Resources[name] = total
		}
		if !placement.IsGPU(name) || p.node == "" {
			continue
		}
		if add {
			if occ.GPUs[name] == nil {
				occ.GPUs[name] = map[string]int64{}
			}
			occ.GPUs[name][p.uid], _ = q.AsInt64()
		} else {
			delete(occ.GPUs[name], p.uid)
			if len(occ.GPUs[name]) == 0 {
				delete(occ.GPUs, name)
			}
		}
	}
	if len(occ.Resources) == 0 {
		delete(i.occupied, p.node)
	} else {
		i.occupied[p.node] = occ
	}
}

func (i *Index) View() View {
	if i.invalid {
		return View{}
	}
	out := View{Nodes: make([]v1.Node, 0, len(i.nodes)), Occupied: make(map[string]placement.Occupancy, len(i.occupied))}
	for _, n := range i.nodes {
		out.Nodes = append(out.Nodes, *n.DeepCopy())
	}
	slices.SortFunc(out.Nodes, func(a, b v1.Node) int { return strings.Compare(a.Name, b.Name) })
	for name, occ := range i.occupied {
		occ.Resources = occ.Resources.DeepCopy()
		occ.GPUs = maps.Clone(occ.GPUs)
		for device, pods := range occ.GPUs {
			occ.GPUs[device] = maps.Clone(pods)
		}
		out.Occupied[name] = occ
	}
	return out
}
