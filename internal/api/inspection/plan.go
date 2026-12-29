package inspection

import (
	"context"
	"encoding/json"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/flow"
)

type plan struct {
	Generation int    `json:"generation"`
	Nodes      []node `json:"nodes"`
}
type execution struct {
	ChildID string `json:"child_run_id"`
	Attempt int    `json:"attempt"`
	Status  string `json:"status"`
}
type node struct {
	Executions []execution `json:"executions,omitempty"`
	ID         string      `json:"id"`
	Kind       string      `json:"kind"`
	Status     string      `json:"status"`
	Next       []string    `json:"next,omitempty"`
}

func projectPlan(s domain.FlowSnapshot) *plan {
	var state struct {
		Spec  *flow.Spec `json:"spec"`
		Nodes map[string]struct {
			Status string `json:"status"`
		} `json:"nodes"`
	}
	if len(s.State) > 2<<20 || json.Unmarshal(s.State, &state) != nil || state.Spec == nil || len(state.Spec.Nodes) > 256 || len(state.Spec.Nodes) == 0 {
		return nil
	}
	if len(s.Nodes) > 512 {
		return nil
	}
	attempts := map[string][]execution{}
	for _, n := range s.Nodes {
		if n.ChildRunID != "" && identifier.MatchString(n.ChildRunID) {
			attempts[n.NodeID] = append(attempts[n.NodeID], execution{n.ChildRunID, n.Attempt, label(n.Status)})
		}
	}
	p := &plan{Generation: s.Generation}
	for _, n := range state.Spec.Nodes {
		item := node{Executions: attempts[n.ID], ID: label(n.ID), Kind: label(string(n.Type)), Status: label(state.Nodes[n.ID].Status)}
		for _, e := range n.Next {
			item.Next = append(item.Next, label(e.To))
		}
		for _, b := range n.Branches {
			item.Next = append(item.Next, label(b))
		}
		if n.Body != "" {
			item.Next = append(item.Next, label(n.Body))
		}
		p.Nodes = append(p.Nodes, item)
	}
	return p
}

// A replacement plan can reuse node IDs. Every ancestor must still point
// to this exact child in its current flow generation.
func (r Reader) checkOwner(ctx context.Context, run domain.Run, owner domain.WorkRunOwner) error {
	for depth := 0; depth < 16; depth++ {
		if run.WorkOwner != nil {
			if *run.WorkOwner == owner && run.ParentRunID == nil && run.FlowDepth == 0 {
				return nil
			}
			return domain.ErrNotFound
		}
		if run.ParentRunID == nil || run.ParentStepID == nil || run.FlowNodeID == "" || run.FlowDepth < 1 || run.InitiatorType != "system" {
			return domain.ErrNotFound
		}
		parent, err := r.Store.GetRun(ctx, run.TenantID, *run.ParentRunID)
		if err != nil {
			return err
		}
		if parent.ID != *run.ParentRunID || parent.TenantID != run.TenantID || parent.FlowDepth != run.FlowDepth-1 {
			return domain.ErrNotFound
		}
		flow, err := r.Store.LoadFlow(ctx, parent.TenantID, parent.ID)
		if err != nil {
			return err
		}
		if flow.RunID != parent.ID {
			return domain.ErrNotFound
		}
		found := false
		for _, n := range flow.Nodes {
			if n.ChildRunID == run.ID && n.NodeID == run.FlowNodeID {
				found = true
				break
			}
		}
		if !found {
			return domain.ErrNotFound
		}
		run = parent
	}
	return domain.ErrNotFound
}
