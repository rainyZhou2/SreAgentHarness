package inspection

import (
	"bytes"
	"context"
	"encoding/json"
	"sort"
	"strconv"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/workbench/forkinput"
)

type call struct {
	Ref          string   `json:"ref"`
	Name         string   `json:"name"`
	Version      string   `json:"version,omitempty"`
	Outcome      string   `json:"outcome"`
	Window       string   `json:"window"`
	Previous     string   `json:"previous,omitempty"`
	Changes      []change `json:"changes,omitempty"`
	Verification string   `json:"verification,omitempty"`
	Verifies     int64    `json:"verifies,omitempty"`
	Offloaded    int      `json:"offloaded,omitempty"`
}

type toolInput struct {
	Name    string          `json:"name"`
	Args    json.RawMessage `json:"args"`
	Version string          `json:"tool_version"`
}

type arguments struct {
	ref    string
	leaves map[string]string
}

type change struct {
	Path string `json:"path"`
	Kind string `json:"kind"`
}

func changes(previous, current arguments) []change {
	var out []change
	for key, v := range current.leaves {
		if old, ok := previous.leaves[key]; !ok {
			out = append(out, change{key, "added"})
		} else if old != v {
			out = append(out, change{key, "changed"})
		}
	}
	for key := range previous.leaves {
		if _, ok := current.leaves[key]; !ok {
			out = append(out, change{key, "removed"})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out
}

func field(key string) string {
	switch key {
	case "labels", "service", "namespace", "cluster", "target", "target_uid", "metric", "query", "selector", "name", "start", "end", "window", "limit", "offset", "region", "replicas", "id", "pod", "container", "resource", "args", "filters", "op", "path", "dimensions", "step", "since", "until":
		return key
	default:
		return fingerprint(key)
	}
}

func flatten(v any, path string, depth int, out map[string]string) bool {
	if depth > 16 || len(out) >= 256 {
		return false
	}
	switch value := v.(type) {
	case map[string]any:
		if len(value) > 0 {
			for k, item := range value {
				if !flatten(item, path+"/"+field(k), depth+1, out) {
					return false
				}
			}
			return true
		}
	case []any:
		if len(value) > 0 {
			for i, item := range value {
				if !flatten(item, path+"/"+strconv.Itoa(i), depth+1, out) {
					return false
				}
			}
			return true
		}
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return false
	}
	if path == "" {
		path = "/"
	}
	out[path] = artifact.Hash(raw)
	return true
}

func decoded(raw json.RawMessage) (any, string) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return nil, ""
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, ""
	}
	return v, artifact.Hash(b)
}

func (r Reader) tools(ctx context.Context, st domain.Step, previous map[string]arguments, item *step) ([]forkinput.Call, string) {
	var tool toolInput
	if st.InputHash == "" || json.Unmarshal(r.read(ctx, st.TenantID, st.InputRef, st.InputHash), &tool) != nil || tool.Name == "" {
		clear(previous)
		return nil, "tool_input_unavailable"
	}
	item.Name = label(tool.Name)
	raw := r.output(ctx, st)
	item.Recorded = raw != nil
	inputs := []toolInput{tool}
	outputs := []json.RawMessage{raw}
	batch := tool.Name == domain.BatchToolName
	if batch {
		var args struct {
			Calls []toolInput `json:"calls"`
		}
		var result struct {
			Observations []json.RawMessage `json:"observations"`
		}
		if json.Unmarshal(tool.Args, &args) != nil || len(args.Calls) == 0 || len(args.Calls) > 16 || json.Unmarshal(raw, &result) != nil || len(result.Observations) != len(args.Calls) {
			clear(previous)
			return nil, "batch_unavailable"
		}
		inputs, outputs = args.Calls, result.Observations
	}
	var calls []forkinput.Call
	gap := ""
	for i, in := range inputs {
		part := 0
		if batch {
			part = i + 1
		}
		ref := cognitive.ObsPartRef(st.Seq, part)
		entry := call{Name: label(in.Name), Ref: ref, Outcome: "unknown", Window: "unknown"}
		value, argsHash := decoded(in.Args)
		args, ok := value.(map[string]any)
		current := arguments{ref: ref, leaves: map[string]string{}}
		if !ok || in.Name == "" || !flatten(args, "", 0, current.leaves) {
			delete(previous, in.Name)
			gap = "tool_arguments_unavailable"
			item.Calls = append(item.Calls, entry)
			continue
		}
		entry.Window = forkinput.Window(args)
		if before, ok := previous[in.Name]; ok {
			entry.Previous = before.ref
			entry.Changes = changes(before, current)
		}
		previous[in.Name] = current
		var obs domain.Observation
		if json.Unmarshal(outputs[i], &obs) != nil || obs.Tool != in.Name || obs.StepSeq != st.Seq || obs.Part != part {
			gap = "observation_unavailable"
			item.Calls = append(item.Calls, entry)
			continue
		}
		if len(obs.Args) > 0 {
			if _, digest := decoded(obs.Args); digest != argsHash {
				gap = "arguments_mismatch"
			}
		}
		switch obs.Outcome {
		case "ok", "denied", "timeout", "error", "rejected", "expired":
			entry.Outcome = obs.Outcome
		}
		if obs.Artifact != nil {
			entry.Offloaded = obs.Artifact.Bytes
		}
		if v := obs.Verification; v != nil {
			entry.Verification = label(v.Verdict)
			entry.Verifies = v.OfStep
		}
		entry.Version = label(obs.ToolVersion)
		item.Calls = append(item.Calls, entry)
		if obs.ToolVersion == "" {
			gap = "tool_version_missing"
			continue
		}
		if batch && (in.Version == "" || in.Version != obs.ToolVersion) {
			gap = "tool_version_mismatch"
			continue
		}
		_, outputHash := decoded(outputs[i])
		outcome := entry.Outcome
		if outcome == "rejected" || outcome == "expired" {
			outcome = "denied"
		}
		calls = append(calls, forkinput.Call{StepSeq: st.Seq, Part: part, Status: string(st.Status), ToolHash: artifact.Hash([]byte(in.Name)), VersionHash: artifact.Hash([]byte(obs.ToolVersion)), ArgsHash: argsHash, OutputHash: outputHash, Outcome: outcome, Window: entry.Window})
	}
	return calls, gap
}
