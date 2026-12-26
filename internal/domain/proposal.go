package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

const MaxProposalBytes = 16 << 10

type ActionProposal struct {
	Name   string          `json:"name"`
	Target string          `json:"target"`
	Args   json.RawMessage `json:"args"`
}

func ParseActionProposal(raw json.RawMessage) (*ActionProposal, error) {
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	if len(raw) > MaxProposalBytes {
		return nil, fmt.Errorf("proposed_action exceeds %d bytes", MaxProposalBytes)
	}
	if err := CheckDecisionJSON(raw); err != nil {
		return nil, err
	}
	var p ActionProposal
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("proposed_action: %w", err)
	}
	if strings.TrimSpace(p.Name) == "" || strings.TrimSpace(p.Target) == "" || len(p.Args) == 0 || p.Args[0] != '{' {
		return nil, fmt.Errorf("proposed_action requires name, target and object args")
	}
	return &p, nil
}

// CheckDecisionJSON rejects shadowed fields before a decoder can silently
// replace an earlier proposal or argument with a later one.
func CheckDecisionJSON(raw json.RawMessage) error {
	if !utf8.Valid(raw) || len(raw) > 1<<20 {
		return fmt.Errorf("invalid decision size or encoding")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := scanDecisionValue(d, 0); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return fmt.Errorf("trailing decision data")
	}
	return nil
}
func scanDecisionValue(d *json.Decoder, depth int) error {
	if depth > 32 {
		return fmt.Errorf("decision nesting limit exceeded")
	}
	tok, err := d.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	keys := map[string]bool{}
	for d.More() {
		if delim == '{' {
			k, err := d.Token()
			if err != nil {
				return err
			}
			key, ok := k.(string)
			key = strings.ToUpper(key)
			if !ok || keys[key] {
				return fmt.Errorf("invalid or duplicate decision key")
			}
			keys[key] = true
		}
		if err := scanDecisionValue(d, depth+1); err != nil {
			return err
		}
	}
	_, err = d.Token()
	return err
}
