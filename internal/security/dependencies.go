package security

import (
	"errors"
	"strings"
)

func (s *Service) Validate(toolsDecorated, commitGuard bool) error {
	if !s.Mode.Valid() {
		return errors.New("invalid security mode")
	}
	var missing []string
	if s.Evaluator == nil {
		missing = append(missing, "policy evaluator")
	}
	if s.Revocations == nil {
		missing = append(missing, "revocation reader")
	}
	if s.Recorder == nil {
		missing = append(missing, "decision recorder")
	}
	if s.FreshRevocations == nil {
		missing = append(missing, "fresh revocation reader")
	}
	if s.Approvals == nil {
		missing = append(missing, "approval verifier")
	}
	if !toolsDecorated {
		missing = append(missing, "tool registry security decorator")
	}
	if !commitGuard {
		missing = append(missing, "security commit guard")
	}
	if len(missing) > 0 {
		return errors.New("security requires " + strings.Join(missing, ", "))
	}
	return nil
}
