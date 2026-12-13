package traceproof

import (
	"testing"
	"time"
)

func TestRequestProof(t *testing.T) {
	a, b := ID{"agent", 1}, ID{"agent", 2}
	node := func(id ID, ts int64) Node {
		u := uint64(1)
		return Node{Event: id, Host: "h", Provider: "cuda", Kind: "activity", Begin: Clock{Normalized: &ts, Uncertainty: &u}}
	}
	g := Graph{Status: "COMPLETE", ClockQuality: "calibrated", Revision: 7, Target: b, Nodes: []Node{node(a, 20), node(b, 50)}, Edges: []Edge{{From: a, To: b, Relation: "CUDA_STREAM_ORDER", Grade: "SEMANTIC", Rule: "stream", Evidence: []ID{a, b}}}}
	g.Coverage.Accepted = 2
	s := Span{ID: "span", Service: "llm", Start: time.Unix(0, 10), End: time.Unix(0, 60), Attributes: map[string]string{"etrace.source_instance": "agent", "etrace.sequence": "2", "batch.id": "b1", "inference.phase": "prefill"}}
	check := func(want string) {
		t.Helper()
		got, err := Link(g, []Span{s}, false)
		if err != nil || got.Level != want {
			t.Fatalf("%+v %v", got, err)
		}
	}
	check("semantic_dependency")
	g.Nodes[0].End = &g.Nodes[1].Begin
	check("correlation")
	g.Nodes[0] = node(a, 9)
	check("correlation")
	g.Nodes[0] = node(a, 20)
	g.Coverage.Accepted = 0
	check("correlation")
	g.Coverage.Accepted = 2
	g.Edges[0].Grade = "INFERRED"
	check("correlation")
	g.Edges[0].Grade = "SEMANTIC"
	g.Truncated = true
	check("correlation")
	g.Truncated = false
	g.Nodes[0].Begin.Uncertainty = nil
	check("correlation")
	g.Nodes[0] = node(a, 90)
	check("correlation")
	g.Nodes[0] = node(a, 20)
	delete(s.Attributes, "etrace.sequence")
	check("correlation")
	g.Nodes = append(g.Nodes, node(a, 30))
	if _, err := Link(g, []Span{s}, false); err == nil {
		t.Fatal("duplicate event")
	}
}
