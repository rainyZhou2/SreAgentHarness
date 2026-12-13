package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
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
