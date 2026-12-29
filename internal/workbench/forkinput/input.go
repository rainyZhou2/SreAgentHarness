// Package forkinput defines the digest-only export shared by the debugger and replay.
package forkinput

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
	"unicode/utf8"
)

const SchemaVersion = 3

type Recording struct {
	SchemaVersion int    `json:"schema_version"`
	ThroughStep   int64  `json:"through_step"`
	ThroughStatus string `json:"through_status,omitempty"`
	Calls         []Call `json:"calls"`
}

type Call struct {
	StepSeq     int64  `json:"step_seq"`
	Part        int    `json:"part,omitempty"`
	Status      string `json:"status"`
	ToolHash    string `json:"tool_hash"`
	VersionHash string `json:"version_hash"`
	ArgsHash    string `json:"args_hash"`
	OutputHash  string `json:"output_hash,omitempty"`
	Outcome     string `json:"outcome"`
	Window      string `json:"window,omitempty"`
}

var digest = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

func ValidDigest(value string) bool { return digest.MatchString(value) }

func (r Recording) Validate() error {
	if r.SchemaVersion != SchemaVersion || r.ThroughStep < 0 || r.Calls == nil || len(r.Calls) > 4096 {
		return errors.New("invalid fork schema, cutoff or call list")
	}
	last := Call{StepSeq: -1}
	for _, c := range r.Calls {
		same := last.StepSeq == c.StepSeq
		if c.StepSeq < 0 || c.StepSeq < last.StepSeq || c.StepSeq > r.ThroughStep ||
			same && (last.Part < 1 || c.Part != last.Part+1 || c.Status != last.Status) ||
			!same && (c.Part < 0 || c.Part > 1) {
			return fmt.Errorf("step %d: invalid sequence or batch position", c.StepSeq)
		}
		if c.Status != "SUCCEEDED" && c.Status != "FAILED" || c.Status == "FAILED" && c.Outcome == "ok" {
			return fmt.Errorf("step %d: missing or inconsistent committed status", c.StepSeq)
		}
		if !ValidDigest(c.ToolHash) || !ValidDigest(c.VersionHash) {
			return fmt.Errorf("step %d: missing tool or version digest", c.StepSeq)
		}
		if !ValidDigest(c.ArgsHash) || (c.Status == "SUCCEEDED" || c.OutputHash != "") && !ValidDigest(c.OutputHash) {
			return fmt.Errorf("step %d: missing arguments or response digest", c.StepSeq)
		}
		switch c.Outcome {
		case "ok", "denied", "timeout", "error", "unknown":
		default:
			return fmt.Errorf("step %d: invalid outcome", c.StepSeq)
		}
		switch c.Window {
		case "", "included", "missing", "unknown":
		default:
			return fmt.Errorf("step %d: invalid time window", c.StepSeq)
		}
		last = c
	}
	if last.StepSeq == r.ThroughStep {
		if r.ThroughStatus != "" && r.ThroughStatus != last.Status {
			return errors.New("inconsistent cutoff status")
		}
	} else if r.ThroughStatus != "SUCCEEDED" && r.ThroughStatus != "FAILED" {
		return errors.New("cutoff is not a committed step")
	}
	return nil
}

func Decode(raw []byte) (Recording, error) {
	var r Recording
	if len(raw) > 2<<20 || !validFields(raw, SchemaVersion) {
		return r, errors.New("invalid, ambiguous or oversized fork input")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&r) != nil {
		return Recording{}, errors.New("invalid fork fields")
	}
	return r, r.Validate()
}

// ValidLegacyFields checks a v2 recording before decoding its raw argument and output documents.
func ValidLegacyFields(raw []byte) bool { return validFields(raw, 2) }

func validFields(raw []byte, schema int) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	return utf8.Valid(raw) && json.Valid(raw) && uniqueFields(d, 0, schema, true)
}

// encoding/json also accepts duplicate fields and case-insensitive aliases.
func uniqueFields(d *json.Decoder, depth, schema int, metadata bool) bool {
	token, err := d.Token()
	if err != nil || depth > 64 || schema == SchemaVersion && (depth > 3 || token == nil) {
		return false
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return true
	}
	seen := map[string]bool{}
	for d.More() {
		childMetadata := metadata
		if delim == '{' {
			k, err := d.Token()
			key, ok := k.(string)
			if err != nil || !ok || seen[key] {
				return false
			}
			if metadata {
				for _, b := range key {
					if b != '_' && (b < 'a' || b > 'z') {
						return false
					}
				}
				childMetadata = key == "calls"
			}
			seen[key] = true
		}
		if !uniqueFields(d, depth+1, schema, childMetadata) {
			return false
		}
	}
	_, err = d.Token()
	return err == nil && (schema != SchemaVersion || (depth != 0 || seen["through_step"]) && (depth != 2 || seen["step_seq"]))
}

func Window(args map[string]any) string {
	fields := args
	if nested, ok := args["window"].(map[string]any); ok {
		fields = nested
	}
	start, hasStart := fields["start"]
	end, hasEnd := fields["end"]
	if !hasStart && !hasEnd {
		return "unknown"
	}
	from, _ := start.(string)
	to, _ := end.(string)
	a, err1 := time.Parse(time.RFC3339, from)
	b, err2 := time.Parse(time.RFC3339, to)
	if err1 != nil || err2 != nil || !a.Before(b) {
		return "missing"
	}
	return "included"
}
