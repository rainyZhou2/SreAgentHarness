package security

import (
	"context"
	"encoding/json"

	"go-sre-harness/internal/domain"
)

// RecheckCommit binds the stored audit entry to this attempt, then uses the
// committing transaction's grant and revocation readers.
func (s Service) RecheckCommit(ctx context.Context, lease domain.Lease, id string, requestJSON, decisionJSON []byte, approvals ApprovalVerifier, reader RevocationReader) error {
	var request Request
	var decision PolicyDecision
	if err := json.Unmarshal(requestJSON, &request); err != nil {
		return &Error{Code: PolicyUnavailable, Message: "security decision request is invalid", Err: err}
	}
	if err := json.Unmarshal(decisionJSON, &decision); err != nil {
		return &Error{Code: PolicyUnavailable, Message: "security decision is invalid", Err: err}
	}
	if id == "" || id != decision.DecisionID {
		return &Error{Code: InvalidRequest, Message: "security decision does not match audit entry"}
	}
	if err := ValidateCommitBinding(lease, request); err != nil {
		return err
	}
	s.Approvals = approvals
	return s.RecheckUsing(ctx, request, decision, reader)
}

func ValidateCommitBinding(lease domain.Lease, request Request) error {
	subject := lease.Subject
	if subject == "" {
		subject = "run:" + lease.RunID
	}
	intent := lease.Intent
	validOperation := request.Operation == ToolExecute || request.Operation == MCPInvoke
	if intent == nil || !validOperation || request.TenantID != lease.TenantID || request.RunID != lease.RunID ||
		request.WorkID != lease.WorkID || request.Subject != subject || request.ActionID != intent.ID ||
		request.RequestID != lease.AttemptID+":"+intent.ID || request.ResourceRef != intent.Target ||
		request.Attributes["tool_name"] != intent.ToolName || request.Attributes["tool_version"] != intent.ToolVersion ||
		request.Risk != string(intent.RiskClass) || request.InputHash != intent.InputHash ||
		(intent.Environment != "" && request.Environment != intent.Environment) {
		return &Error{Code: InvalidRequest, Message: "security decision is not bound to the leased action"}
	}
	return nil
}
