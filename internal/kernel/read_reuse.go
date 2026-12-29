package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/flow"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/profile"
)

func (w *Worker) readFingerprint(ctx context.Context, lease domain.Lease, g goalDoc, rules profile.Rules, c flow.ChildSpec) (string, error) {
	if c.Type != flow.NodeTool || !c.Projected || w.tools == nil || !g.Context.ToolAllowed(c.Tool) {
		return "", nil
	}
	if w.cfg.ToolToggles != nil {
		off, err := w.cfg.ToolToggles.DisabledTools(ctx, lease.TenantID)
		if err != nil {
			return "", err
		}
		if off[c.Tool] {
			return "", nil
		}
	}
	t, ok := w.tools.LookupFor(lease.TenantID, c.Tool)
	if !ok {
		return "", nil
	}
	raw := t.Descriptor()
	args, err := json.Marshal(c.Args)
	if err != nil {
		return "", err
	}
	pd, d := rules.WithToolApproval(g.Context).DecideCall(ctx, w.policy, profile.Call{TenantID: lease.TenantID, RunID: lease.RunID, Name: c.Tool, Args: args}, &raw)
	if d == nil || d.Risk != domain.RiskR0 || d.Version == "" || pd.Verdict != policy.Allow {
		return "", nil
	}
	b, err := json.Marshal([]any{lease.TenantID, lease.RunID, lease.ProfileID, lease.ProfileVersion, lease.GoalRef, lease.Subject, lease.Environment, d, c})
	if err != nil {
		return "", err
	}
	return artifact.Hash(b), nil
}

func (w *Worker) advanceGraph(ctx context.Context, lease domain.Lease, g goalDoc, rules profile.Rules, spec *flow.Spec, st *flow.State, results map[string]flow.NodeResult, previous *domain.FlowSnapshot) (flow.Action, []domain.EmittedEvent, error) {
	var prior flow.State
	if previous != nil && len(previous.State) > 0 {
		if err := json.Unmarshal(previous.State, &prior); err != nil {
			return flow.Action{}, nil, fmt.Errorf("previous flow: %w", err)
		}
	}
	var events []domain.EmittedEvent
	for {
		action, err := flow.Step(*spec, st, results)
		if err != nil || len(action.Children) == 0 {
			return action, events, err
		}
		results = map[string]flow.NodeResult{}
		remaining := make([]flow.ChildSpec, 0, len(action.Children))
		for _, child := range action.Children {
			node := specNode(spec, child.NodeID)
			if node.ReuseMaxAgeMS == 0 {
				remaining = append(remaining, child)
				continue
			}
			digest, err := w.readFingerprint(ctx, lease, g, rules, child)
			if err != nil {
				return flow.Action{}, nil, err
			}
			current := st.Nodes[node.ID]
			current.ReadFingerprint = digest
			old := prior.Nodes[node.ID]
			if digest != "" && old != nil && old.Status == flow.NodeSucceeded && old.ReadFingerprint == digest && old.Output != nil && old.ReusedFrom == "" {
				for _, attempt := range previous.Nodes {
					age := time.Since(attempt.CreatedAt)
					if attempt.NodeID == node.ID && attempt.Status == "SUCCEEDED" && attempt.Attempt == old.Attempts && attempt.OutputRef != "" && age >= 0 && age <= time.Duration(node.ReuseMaxAgeMS)*time.Millisecond {
						results[node.ID] = flow.NodeResult{Status: "SUCCEEDED", Attempt: child.Attempt, Output: old.Output}
						current.ReusedFrom = attempt.OutputRef
						events = append(events, domain.EmittedEvent{Type: "flow.read_reused", Payload: map[string]any{"node_id": node.ID, "source_generation": previous.Generation, "source_attempt": attempt.Attempt, "input_hash": digest, "output_ref": attempt.OutputRef}})
						break
					}
				}
			}
			if current.ReusedFrom == "" {
				remaining = append(remaining, child)
			}
		}
		if len(remaining) > 0 {
			for id, result := range results {
				st.Nodes[id].Status, st.Nodes[id].Output = flow.NodeSucceeded, result.Output
			}
			action.Children = remaining
			return action, events, nil
		}
	}
}
