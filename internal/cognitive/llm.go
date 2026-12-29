package cognitive

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/domain"
	gw "go-sre-harness/internal/gateway"
)

// DeltaPublisher receives token-level events for live display. It is
// best-effort: the decision artifact, not the delta stream, is the record.
type DeltaPublisher interface {
	PublishDelta(tenantID, runID, stepID, modelRequestID string, ev gw.Event)
}

// LLM is the model-backed strategy: Context Assembler → manifest artifact →
// Model Gateway (ledgered, fenced) → validated Decision.
type LLM struct {
	Gateway   *gw.Gateway
	Artifacts artifact.Store
	Assembler ContextBuilder
	Alias     string
	Deltas    DeltaPublisher
}

func (l *LLM) Name() string { return "llm:" + l.Alias }

func (l *LLM) Decide(ctx context.Context, in ReasoningInput) (domain.Decision, error) {
	in.Skills = slices.DeleteFunc(slices.Clone(in.Skills), func(s Skill) bool { return len(s.ModelCompat) > 0 && !slices.Contains(s.ModelCompat, l.Alias) })
	dataClass := ""
	if in.Time != nil {
		dataClass = in.Time.DataClass
	}
	purpose, ordinal := "reason", in.Call.RepairNo
	if in.Call.SampleNo > 0 {
		purpose, ordinal = "sample", in.Call.SampleNo
	}
	scope := gw.Scope{Purpose: purpose, Ordinal: ordinal, RunBudgetMicros: in.Call.RunBudgetMicros, TenantID: in.Call.TenantID, RunID: in.Call.RunID, WorkID: in.Call.WorkID,
		Subject: in.Call.Subject, Environment: in.Call.Environment, DataClass: dataClass, StepID: in.Call.StepID,
		StepAttemptID: in.Call.AttemptID, WorkerID: in.Call.WorkerID, FenceToken: in.Call.FenceToken,
		ContextSnapshotID: in.ContextSnapshotID, Priority: in.Call.Priority}
	req, man, err := l.prepare(in, scope)
	if err != nil {
		return domain.Decision{}, err
	}
	mj, _ := json.Marshal(man)
	manRef, _, err := l.Artifacts.Put(ctx, in.Call.TenantID, "prompt-manifest", mj)
	if err != nil {
		return domain.Decision{}, domain.Retryable(fmt.Errorf("store manifest: %w", err), 0)
	}
	scope.ManifestRef = manRef

	var sink gw.Sink
	if l.Deltas != nil || in.OnToolCall != nil {
		calls := map[int]*streamCall{}
		sink = func(ev gw.Event) {
			if l.Deltas != nil {
				l.Deltas.PublishDelta(in.Call.TenantID, in.Call.RunID, in.Call.StepID, ev.ModelRequestID, ev)
			}
			if in.OnToolCall != nil {
				if name, args, ok := trackToolCall(calls, ev); ok {
					in.OnToolCall(name, args)
				}
			}
		}
	}
	resp, err := l.Gateway.Generate(ctx, scope, req, sink)
	if err != nil {
		return domain.Decision{}, mapGatewayError(err)
	}
	d, err := in.parseDecision(resp)
	if err != nil {
		// Structurally unusable output: the kernel sends the problem back to
		// the model; past its repair budget it re-asks (bounded by the
		// step's attempts).
		return domain.Decision{}, domain.Retryable(&InvalidOutputError{Err: err}, 0)
	}
	d.ModelRequestID, d.ManifestRef, d.RenderedRequestHash = resp.ModelRequestID, manRef, man.RenderedRequestHash
	d.Model = resp.ResolvedModel
	d.MemoryRefs = man.MemoryRefs
	// EvidenceRefs are the model's own citations only; the evidence it was
	// shown is recorded in the manifest. Filling them in would let an
	// uncited conclusion pass the citation and verifier checks.
	return d, nil
}

func (in ReasoningInput) requiresConclusion() bool {
	return in.Time != nil && in.Time.ReadOnly && (in.Time.Source == "work:incident" || strings.HasPrefix(in.Time.Source, "work:") && in.Time.Labels["work_proposal"] == "required")
}

func (in ReasoningInput) conclusionOnly() bool {
	// A read needs both a tool step and another reasoning step. Reserve
	// the final turn even on stores whose first step is numbered zero.
	return in.requiresConclusion() && in.MaxSteps > 0 && in.StepSeq >= int64(in.MaxSteps)-2
}

func (in ReasoningInput) parseDecision(resp gw.Response) (domain.Decision, error) {
	if in.conclusionOnly() && (len(resp.ToolCalls) != 1 || resp.ToolCalls[0].Name != ConclusionTool) {
		return domain.Decision{}, fmt.Errorf("step budget requires a single %s with available evidence and any remaining uncertainty", ConclusionTool)
	}
	if in.requiresConclusion() && len(resp.ToolCalls) == 0 {
		return domain.Decision{}, fmt.Errorf("a structured assignment requires a read-only tool call or %s with the findings and any remaining uncertainty", ConclusionTool)
	}
	return decisionFromResponse(resp)
}

// streamCall accumulates one streamed tool call.
type streamCall struct {
	name string
	args []byte
}

// trackToolCall folds stream events and returns each tool call once it is
// complete.
func trackToolCall(calls map[int]*streamCall, ev gw.Event) (string, json.RawMessage, bool) {
	switch ev.Type {
	case gw.EvToolCallDelta:
		c := calls[ev.Index]
		if c == nil {
			c = &streamCall{}
			calls[ev.Index] = c
		}
		if ev.ToolName != "" {
			c.name = ev.ToolName
		}
		c.args = append(c.args, ev.ArgsDelta...)
	case gw.EvToolCallComplete:
		c := calls[ev.Index]
		delete(calls, ev.Index)
		name, args := ev.ToolName, ev.Args
		if c != nil {
			if name == "" {
				name = c.name
			}
			if len(args) == 0 {
				args = c.args
			}
		}
		if name == "" {
			return "", nil, false
		}
		if len(strings.TrimSpace(string(args))) == 0 {
			args = json.RawMessage(`{}`)
		}
		return name, append(json.RawMessage(nil), args...), true
	}
	return "", nil, false
}

// InvalidOutputError is a model response the kernel cannot turn into a
// decision (no tool call, unparseable arguments, unknown shape).
type InvalidOutputError struct{ Err error }

func (e *InvalidOutputError) Error() string { return "unusable response: " + e.Err.Error() }
func (e *InvalidOutputError) Unwrap() error { return e.Err }

func mapGatewayError(err error) error {
	ge, ok := gw.AsError(err)
	if !ok {
		return domain.Retryable(err, 0)
	}
	switch {
	case ge.Code == gw.ErrFenceLost:
		return fmt.Errorf("%w: %v", domain.ErrLeaseLost, ge)
	case ge.Code == gw.ErrCancelled:
		return context.Canceled
	case ge.Code == gw.ErrBudgetExceeded:
		return domain.Retryable(ge, 5*time.Minute)
	case ge.Retryable():
		return domain.Retryable(ge, ge.RetryAfter)
	}
	return ge // permanent: policy rejection, capability mismatch, refusal, context window
}
