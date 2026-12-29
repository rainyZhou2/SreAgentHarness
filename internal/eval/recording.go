package eval

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/memory"
	"go-sre-harness/internal/profile"
	"go-sre-harness/internal/tools"
)

type callKey struct {
	name, args string
}

type recordedCalls map[callKey][]RecordedCall

func indexCalls(rec Recording) recordedCalls {
	calls := make(recordedCalls)
	for _, c := range rec.Calls {
		key := callKey{c.Tool, canon(c.Args)}
		calls[key] = append(calls[key], c)
	}
	return calls
}

func (calls recordedCalls) take(call domain.ToolCall, d tools.Descriptor) (RecordedCall, bool) {
	key := callKey{call.Name, canon(call.Args)}
	queue := calls[key]
	if len(queue) == 0 {
		return RecordedCall{}, false
	}
	c := queue[0]
	calls[key] = queue[1:]
	if c.Version != "" && c.Version != d.Version || c.Target != "" && c.Target != tools.Target(d, call.Args) {
		return RecordedCall{}, false
	}
	return c, true
}

const recordingVersion = 2

func (s *Service) record(ctx context.Context, tenant string, run domain.Run) (Recording, string, []string, error) {
	rec := Recording{SchemaVersion: recordingVersion}
	var doc struct {
		Goal    string              `json:"goal"`
		Context *domain.GoalContext `json:"context"`
	}
	raw, err := s.Artifacts.Get(ctx, tenant, run.GoalRef)
	if err != nil && !errors.Is(err, artifact.ErrNotFound) {
		return rec, "", nil, err
	}
	if json.Unmarshal(raw, &doc) != nil || strings.TrimSpace(doc.Goal) == "" {
		rec.InvalidReason = "INVALID_GOAL"
	}
	rec.Goal, _ = memory.Redact(doc.Goal)
	specData, err := s.Store.ProfileSpec(ctx, tenant, run.ProfileID, run.ProfileVersion)
	if err != nil {
		return rec, "", nil, err
	}
	spec, err := profile.Parse(specData)
	if err != nil {
		return rec, "", nil, err
	}
	rules, err := profile.Compile(run.ProfileID, spec)
	if err != nil {
		return rec, "", nil, err
	}
	steps, err := s.Store.ListSteps(ctx, tenant, run.ID)
	if err != nil {
		return rec, "", nil, err
	}
	intents, err := s.Store.EvalIntents(ctx, tenant, run.ID)
	if err != nil {
		return rec, "", nil, err
	}
	environment := ""
	versions := map[string]string{}
	for _, st := range steps {
		if st.Kind != domain.StepTool {
			continue
		}
		in, ok := intents[st.ID]
		if !ok || in.Environment == "" || in.ToolVersion == "" || in.InputHash != st.InputHash || environment != "" && environment != in.Environment {
			rec.InvalidReason = "UNBOUND_TOOL_INTENT"
			continue
		}
		environment = in.Environment
		calls, err := s.recordStep(ctx, tenant, st, in)
		if err != nil && !errors.Is(err, artifact.ErrNotFound) {
			return rec, "", nil, err
		}
		if len(calls) == 0 {
			rec.InvalidReason = "INVALID_TOOL_RECORD"
			continue
		}
		for i, call := range calls {
			if st.Status == domain.StepSucceeded || st.Status == domain.StepFailed {
				calls[i].StepSeq = st.Seq
			}
			if v := versions[call.Tool]; v != "" && v != call.Version {
				rec.InvalidReason = "TOOL_VERSION_CHANGED"
			}
			versions[call.Tool] = call.Version
		}
		rec.Calls = append(rec.Calls, calls...)
	}
	if environment == "" {
		environment = "unknown"
		rec.InvalidReason = "UNKNOWN_ENVIRONMENT"
	}
	allowed := []string{}
	for _, d := range rules.Visible(s.Registry.DescriptorsFor(tenant)) {
		if versions[d.Name] != d.Version || d.Version == "" || !doc.Context.ToolAllowed(d.Name) || doc.Context != nil && doc.Context.ReadOnly && d.Risk.HasSideEffects() {
			continue
		}
		allowed = append(allowed, d.Name)
	}
	return rec, environment, allowed, nil
}

func (s *Service) recordStep(ctx context.Context, tenant string, st domain.Step, in domain.ActionIntent) ([]RecordedCall, error) {
	raw, err := s.Artifacts.Get(ctx, tenant, st.InputRef)
	if err != nil {
		return nil, err
	}
	var call domain.ToolCall
	if json.Unmarshal(raw, &call) != nil || call.Name != in.ToolName || call.Name == "" || !json.Valid(call.Args) {
		return nil, nil
	}
	rc := RecordedCall{Tool: call.Name, Version: in.ToolVersion, Target: in.Target, Args: call.Args, Outcome: st.Status.ObservationOutcome()}
	if st.Status != domain.StepSucceeded {
		if st.StatusReason != nil {
			rc.Note = *st.StatusReason
		}
		return []RecordedCall{rc}, nil
	}
	if st.OutputRef == nil {
		return nil, nil
	}
	raw, err = s.Artifacts.Get(ctx, tenant, *st.OutputRef)
	if err != nil {
		return nil, err
	}
	if call.Name == domain.BatchToolName {
		return s.recordBatch(tenant, st.Seq, call.Args, raw), nil
	}
	var o domain.Observation
	if json.Unmarshal(raw, &o) != nil || o.Tool != call.Name || o.StepSeq != st.Seq || o.Outcome == "" {
		return nil, nil
	}
	rc.Output, rc.Outcome, rc.Note, rc.Trust = o.Content, o.Outcome, o.Note, o.TrustTag
	return []RecordedCall{rc}, nil
}

func (s *Service) recordBatch(tenant string, seq int64, args, raw json.RawMessage) []RecordedCall {
	var batch struct {
		Calls []struct {
			Name    string           `json:"name"`
			Args    json.RawMessage  `json:"args"`
			Version string           `json:"tool_version"`
			Risk    domain.RiskClass `json:"risk"`
		} `json:"calls"`
	}
	var result struct {
		Observations []domain.Observation `json:"observations"`
	}
	if json.Unmarshal(args, &batch) != nil || json.Unmarshal(raw, &result) != nil || len(batch.Calls) != len(result.Observations) {
		return nil
	}
	calls := make([]RecordedCall, 0, len(batch.Calls))
	for i, c := range batch.Calls {
		o := result.Observations[i]
		if c.Risk != domain.RiskR0 || o.StepSeq != seq || o.Part != i+1 || o.Tool != c.Name || canon(o.Args) != canon(c.Args) || o.Outcome == "" {
			return nil
		}
		tool, ok := s.Registry.LookupFor(tenant, c.Name)
		if !ok {
			return nil
		}
		d := tool.Descriptor()
		if d.Version != c.Version || d.Risk != c.Risk {
			return nil
		}
		calls = append(calls, RecordedCall{Tool: c.Name, Version: c.Version, Target: tools.Target(d, c.Args), Args: c.Args, Outcome: o.Outcome, Output: o.Content, Note: o.Note, Trust: o.TrustTag})
	}
	return calls
}

func (s *Service) loadRecording(ctx context.Context, tenant string, c *Case) string {
	raw, err := s.Artifacts.Get(ctx, tenant, c.RecordingRef)
	if err != nil {
		return "RECORDING_UNAVAILABLE"
	}
	var rec Recording
	if json.Unmarshal(raw, &rec) != nil || rec.SchemaVersion != recordingVersion || rec.Plan != nil {
		return "INVALID_RECORDING"
	}
	if rec.InvalidReason != "" {
		return rec.InvalidReason
	}
	if rec.Goal == "" || rec.Goal != c.Goal || c.Environment == "" || c.Environment == "unknown" || c.AllowedTools == nil {
		return "UNBOUND_RECORDING"
	}
	if len(c.GroundTruth.RootCauseLabels) == 0 {
		return "MISSING_LABEL"
	}
	for _, call := range rec.Calls {
		if call.Tool == "" || call.Version == "" || len(call.Args) == 0 || !slices.Contains(c.AllowedTools, call.Tool) {
			return "UNBOUND_TOOL_INTENT"
		}
		switch call.Outcome {
		case "ok":
			if len(call.Output) == 0 || string(call.Output) == "null" {
				return "MISSING_OBSERVATION"
			}
		case "blocked", "denied", "rejected", "expired", "failed", "error":
		default:
			return "INVALID_OBSERVATION"
		}
	}
	c.Recording = rec
	return ""
}
