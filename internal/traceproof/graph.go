package traceproof

import (
	"fmt"
	"strconv"
	"time"
)

type ID struct {
	Source string `json:"source_instance"`
	Seq    uint64 `json:"sequence,string"`
}
type Clock struct {
	Normalized  *int64  `json:"normalized_ns,string,omitempty"`
	Uncertainty *uint64 `json:"uncertainty_ns,string,omitempty"`
}
type Node struct {
	Event    ID     `json:"event"`
	Host     string `json:"host"`
	Provider string `json:"provider"`
	Kind     string `json:"kind"`
	Begin    Clock  `json:"begin"`
	End      *Clock `json:"end,omitempty"`
}
type Edge struct {
	From     ID     `json:"prerequisite"`
	To       ID     `json:"dependent"`
	Relation string `json:"relation"`
	Grade    string `json:"grade"`
	Rule     string `json:"rule"`
	Evidence []ID   `json:"evidence_refs"`
}
type Graph struct {
	Tenant       string   `json:"tenant"`
	Job          string   `json:"job_id"`
	Revision     uint64   `json:"graph_revision,string"`
	Target       ID       `json:"target"`
	Status       string   `json:"status"`
	ClockQuality string   `json:"clock_quality"`
	Truncated    bool     `json:"truncated"`
	Unknown      []string `json:"unknown_reasons"`
	Coverage     struct {
		Accepted  uint32 `json:"accepted_events"`
		Conflicts uint32 `json:"conflicting_ids"`
		Gaps      uint32 `json:"sources_with_gaps"`
		Rejected  uint32 `json:"rejected_events"`
	} `json:"coverage"`
	Nodes []Node `json:"-"`
	Edges []Edge `json:"-"`
}
type Span struct {
	ID         string            `json:"span_id"`
	Service    string            `json:"service"`
	Start      time.Time         `json:"start"`
	End        time.Time         `json:"end"`
	Attributes map[string]string `json:"attributes"`
	Events     []Wait            `json:"events"`
}
type Wait struct {
	Trace  string    `json:"trace_id"`
	Span   string    `json:"span_id"`
	Node   string    `json:"node"`
	Thread int       `json:"tid"`
	Reason string    `json:"reason"`
	Start  time.Time `json:"start"`
	End    time.Time `json:"end"`
}
type Proof struct {
	Level        string `json:"level"`
	Reason       string `json:"reason,omitempty"`
	Span         string `json:"span_id,omitempty"`
	Revision     uint64 `json:"graph_revision,string"`
	Target       ID     `json:"target"`
	Nodes        []Node `json:"nodes,omitempty"`
	Dependencies []Edge `json:"dependencies,omitempty"`
}

func (n Node) bounds() (int64, int64, bool) {
	if n.Host == "" || n.Provider == "" || n.Kind == "" {
		return 0, 0, false
	}
	lo, hi, ok := n.Begin.bounds()
	if !ok || n.End == nil {
		return lo, hi, ok
	}
	_, end, ok := n.End.bounds()
	return lo, end, ok && end >= hi && *n.End.Normalized >= *n.Begin.Normalized
}

func (c Clock) bounds() (int64, int64, bool) {
	if c.Normalized == nil || c.Uncertainty == nil || *c.Uncertainty > uint64(time.Hour) || *c.Normalized <= int64(*c.Uncertainty) {
		return 0, 0, false
	}
	t, u := *c.Normalized, int64(*c.Uncertainty)
	return t - u, t + u, t+u >= t
}

func semantic(e Edge, nodes map[ID]Node) bool {
	if e.Grade != "SEMANTIC" || e.Rule == "" || len(e.Evidence) == 0 {
		return false
	}
	switch e.Relation {
	case "SCHED_WAKE", "SCHED_DISPATCH", "LOCK_RELEASE", "CUDA_STREAM_ORDER", "CUDA_EVENT_RECORD", "COLLECTIVE_PHASE", "RDMA_COMPLETION":
	default:
		return false
	}
	for _, ref := range e.Evidence {
		if _, ok := nodes[ref]; !ok {
			return false
		}
	}
	_, end, ok := nodes[e.From].bounds()
	start, _, valid := nodes[e.To].bounds()
	return ok && valid && end < start
}

func Link(g Graph, spans []Span, partial bool) (Proof, error) {
	p := Proof{Level: "correlation", Reason: "missing unique span and event binding", Revision: g.Revision, Target: g.Target}
	nodes := map[ID]Node{}
	for _, n := range g.Nodes {
		if _, ok := nodes[n.Event]; ok || n.Event.Source == "" || n.Event.Seq == 0 {
			return Proof{}, fmt.Errorf("ambiguous graph event")
		}
		nodes[n.Event] = n
	}
	target, ok := nodes[g.Target]
	if !ok {
		return Proof{}, fmt.Errorf("missing graph target")
	}
	lo, hi, valid := target.bounds()
	var span Span
	for _, s := range spans {
		if !valid || s.ID == "" || s.Attributes["etrace.source_instance"] != g.Target.Source || s.Attributes["etrace.sequence"] != strconv.FormatUint(g.Target.Seq, 10) || s.Start.UnixNano() > lo || s.End.UnixNano() < hi {
			continue
		}
		if p.Span != "" {
			p.Span = ""
			return p, nil
		}
		p.Span = s.ID
		span = s
	}
	if p.Span == "" {
		return p, nil
	}
	if partial || g.Truncated || g.Status != "COMPLETE" || g.ClockQuality != "calibrated" || g.Revision == 0 || len(g.Unknown) > 0 || int(g.Coverage.Accepted) < len(nodes) || g.Coverage.Conflicts != 0 || g.Coverage.Gaps != 0 || g.Coverage.Rejected != 0 {
		p.Reason = "incomplete graph, trace or clock coverage"
		return p, nil
	}
	for id, n := range nodes {
		start, end, ok := n.bounds()
		if !ok || start < span.Start.UnixNano() || end > span.End.UnixNano() {
			delete(nodes, id)
		}
	}
	parents := map[ID][]Edge{}
	for _, e := range g.Edges {
		if semantic(e, nodes) {
			parents[e.To] = append(parents[e.To], e)
		}
	}
	seen := map[ID]bool{g.Target: true}
	p.Nodes = []Node{target}
	for i := 0; i < len(p.Nodes); i++ {
		for _, e := range parents[p.Nodes[i].Event] {
			p.Dependencies = append(p.Dependencies, e)
			if !seen[e.From] {
				seen[e.From] = true
				p.Nodes = append(p.Nodes, nodes[e.From])
			}
		}
	}
	p.Reason = "no time-ordered semantic dependency to this target"
	if len(p.Dependencies) > 0 {
		p.Level = "semantic_dependency"
		p.Reason = ""
	}
	return p, nil
}
