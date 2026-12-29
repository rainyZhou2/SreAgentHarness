package flow

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
)

type Budget struct {
	MaxInputTokens int `json:"max_input_tokens,omitempty"`
	DeadlineMS     int `json:"deadline_ms,omitempty"`
}

func (b Budget) Intersect(other Budget) Budget {
	if b.MaxInputTokens == 0 || other.MaxInputTokens > 0 && other.MaxInputTokens < b.MaxInputTokens {
		b.MaxInputTokens = other.MaxInputTokens
	}
	if b.DeadlineMS == 0 || other.DeadlineMS > 0 && other.DeadlineMS < b.DeadlineMS {
		b.DeadlineMS = other.DeadlineMS
	}
	return b
}

type BranchQuorum struct {
	Policy     string   `json:"policy"`
	N          int      `json:"n,omitempty"`
	Required   []string `json:"required_branches,omitempty"`
	Completion string   `json:"completion,omitempty"`
}

const earlyReadOnly = "early_read_only"

type BranchSeal struct {
	NodeID  string         `json:"node_id"`
	Adopted []string       `json:"adopted"`
	Cancel  map[string]int `json:"cancel,omitempty"`
	Digest  string         `json:"digest"`
}

func (q *BranchQuorum) validate(n *Node, index map[string]*Node) error {
	if q == nil {
		return nil
	}
	if n.Type != NodeParallel || n.OnError == "continue" {
		return fmt.Errorf("flow: branch_quorum requires a fail-closed parallel node %q", n.ID)
	}
	if q.Completion != "" && q.Completion != "all" && q.Completion != earlyReadOnly {
		return fmt.Errorf("flow: invalid completion on %q", n.ID)
	}
	switch q.Policy {
	case "n_of_m":
		if q.N < 1 || q.N > len(n.Branches) {
			return fmt.Errorf("flow: branch_quorum n out of range on %q", n.ID)
		}
	case "any", "all":
		if q.N != 0 {
			return fmt.Errorf("flow: n requires n_of_m on %q", n.ID)
		}
	default:
		return fmt.Errorf("flow: invalid branch_quorum policy on %q", n.ID)
	}
	seen := map[string]bool{}
	for _, id := range q.Required {
		if seen[id] || !containsString(n.Branches, id) {
			return fmt.Errorf("flow: invalid required branch %q", id)
		}
		seen[id] = true
	}
	if q.Completion == earlyReadOnly {
		for _, id := range n.Branches {
			if b := index[id]; b == nil || b.Type != NodeAgent && b.Type != NodeTool {
				return fmt.Errorf("flow: early read requires direct agent or tool branch %q", id)
			}
		}
	}
	return nil
}

func (q *BranchQuorum) decision(n *Node, status func(string) NodeStatus) (ready, success bool) {
	k := q.N
	switch q.Policy {
	case "any":
		k = 1
	case "all":
		k = len(n.Branches)
	}
	s, u := 0, 0
	for _, id := range n.Branches {
		switch st := status(id); {
		case st == NodeSucceeded:
			s++
		case !st.terminal():
			u++
		}
	}
	if u > 0 && q.Completion != earlyReadOnly {
		return false, false
	}
	if s+u < k {
		return true, false
	}
	missing := false
	for _, id := range q.Required {
		st := status(id)
		if st.terminal() && st != NodeSucceeded {
			return true, false
		}
		missing = missing || st != NodeSucceeded
	}
	return s >= k && !missing, s >= k && !missing
}

// EarlyReady uses only committed attempts. The coordinator still checks the
// actual outputs for conflicts before sealing the quorum under its lease.
func EarlyReady(state json.RawMessage, results map[string]NodeResult) (bool, error) {
	var st State
	if err := json.Unmarshal(state, &st); err != nil {
		return false, err
	}
	if st.Spec == nil {
		return false, nil
	}
	for i := range st.Spec.Nodes {
		n := &st.Spec.Nodes[i]
		if n.ID != st.Current || n.Quorum == nil || n.Quorum.Completion != earlyReadOnly {
			continue
		}
		ready, _ := n.Quorum.decision(n, func(id string) NodeStatus {
			ns := st.Nodes[id]
			r, ok := results[id]
			if ns == nil {
				return NodePending
			}
			if !ok || ns.Attempts != r.Attempt || ns.Status != NodeRunning {
				return ns.Status
			}
			switch r.Status {
			case "SUCCEEDED":
				return NodeSucceeded
			case "FAILED", "CANCELLED":
				return NodeFailed
			}
			return NodeRunning
		})
		return ready, nil
	}
	return false, nil
}

func (st *State) resolveQuorum(n *Node, ns *NodeState) (bool, error) {
	ready, success := n.Quorum.decision(n, func(id string) NodeStatus { return st.Nodes[id].Status })
	if !ready {
		return false, nil
	}
	if !success {
		return false, fmt.Errorf("required branch failed or quorum unreachable")
	}
	seal := BranchSeal{NodeID: n.ID, Cancel: map[string]int{}}
	out := map[string]any{}
	for _, id := range n.Branches {
		child := st.Nodes[id]
		if child.Status == NodeSucceeded {
			if m, ok := child.Output.(map[string]any); ok && (truthy(m["contradictions"]) || truthy(m["conflict"])) {
				return false, fmt.Errorf("unresolved conflict from %q", id)
			}
			seal.Adopted = append(seal.Adopted, id)
			out[id] = child.Output
		} else if !child.Status.terminal() {
			seal.Cancel[id] = child.Attempts
		}
	}
	b, err := json.Marshal(out)
	if err != nil {
		return false, err
	}
	seal.Digest = fmt.Sprintf("%x", sha256.Sum256(b))
	for id := range seal.Cancel {
		st.Nodes[id].Status = NodeSkipped
	}
	st.Seals = append(st.Seals, seal)
	ns.Output, ns.Status = out, NodeSucceeded
	return true, nil
}

func covers(refs []string, ref string) bool {
	for _, prefix := range refs {
		if ref == prefix || strings.HasPrefix(ref, prefix+".") {
			return true
		}
	}
	return false
}

func (s Spec) validateProjection(n, parent *Node, index map[string]*Node, inputs map[string]bool) error {
	if n.Budget != nil && (n.Budget.MaxInputTokens < 0 || n.Budget.MaxInputTokens > 1<<24 || n.Budget.DeadlineMS < 0 || n.Budget.DeadlineMS > 86400000) {
		return fmt.Errorf("flow: invalid budget for %q", n.ID)
	}
	if (n.Budget != nil || n.InputRefs != nil) && n.Type != NodeParallel && n.Type != NodeTool && n.Type != NodeAgent && n.Type != NodeSubflow {
		return fmt.Errorf("flow: invalid child options on %q", n.ID)
	}
	refs := n.InputRefs
	if refs != nil && (len(refs) == 0 || len(refs) > 128) {
		return fmt.Errorf("flow: invalid input_refs size for %q", n.ID)
	}
	owner := n
	if parent != nil {
		owner = parent
		if refs == nil {
			refs = parent.InputRefs
		}
	}
	if len(refs) == 0 {
		return nil
	}
	for i, ref := range refs {
		path := strings.Split(ref, ".")
		if len(path) < 2 || len(path) > 16 || len(ref) > 512 || covers(refs[:i], ref) || covers(refs[i+1:], ref) {
			return fmt.Errorf("flow: invalid or overlapping input ref %q", ref)
		}
		for _, part := range path {
			if !idRE.MatchString(part) && !varRE.MatchString(part) {
				return fmt.Errorf("flow: invalid input ref %q", ref)
			}
		}
		if parent != nil && len(parent.InputRefs) > 0 && !covers(parent.InputRefs, ref) {
			return fmt.Errorf("flow: %q expands parent input projection", n.ID)
		}
		switch path[0] {
		case "inputs":
			if len(inputs) > 0 && !inputs[path[1]] {
				return fmt.Errorf("flow: undeclared input %q", path[1])
			}
		case "nodes", "vars":
			var src *Node
			if path[0] == "nodes" {
				if len(path) < 3 || path[2] != "output" {
					return fmt.Errorf("flow: only node output may be projected")
				}
				src = index[path[1]]
				for _, p := range index {
					if p.Type == NodeParallel && containsString(p.Branches, path[1]) {
						src = p
					}
				}
			} else {
				for _, p := range index {
					if p.Type == NodeInput && p.Output == path[1] {
						if src != nil {
							return fmt.Errorf("flow: ambiguous variable %q", ref)
						}
						src = p
					}
				}
			}
			if src == nil || src.ID == owner.ID || s.reaches(index, s.Entry, owner.ID, map[string]bool{src.ID: true}) {
				return fmt.Errorf("flow: input ref %q not guaranteed before %q", ref, n.ID)
			}
		default:
			return fmt.Errorf("flow: invalid input ref %q", ref)
		}
	}
	if n.Type == NodeTool && len(n.Args) > 0 {
		var args map[string]any
		if err := json.Unmarshal(n.Args, &args); err != nil {
			return err
		}
		return ValidateInterpolations(args, func(path []string) error {
			ref := strings.Join(path, ".")
			if strings.HasPrefix(ref, "input.") {
				ref = "inputs." + strings.TrimPrefix(ref, "input.")
			}
			if !covers(refs, ref) {
				return fmt.Errorf("flow: tool argument outside input_refs on %q", n.ID)
			}
			return nil
		})
	}
	return nil
}

func project(input map[string]any, refs []string) (map[string]any, error) {
	out := map[string]any{}
	for _, ref := range refs {
		path := strings.Split(ref, ".")
		src, dst := input, out
		for i, k := range path {
			v, ok := src[k]
			if !ok || v == nil {
				return nil, fmt.Errorf("missing input ref %q", ref)
			}
			if i == len(path)-1 {
				dst[k] = v
				break
			}
			src, ok = v.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("invalid input ref %q", ref)
			}
			if dst[k] == nil {
				dst[k] = map[string]any{}
			}
			dst = dst[k].(map[string]any)
		}
	}
	return out, nil
}
