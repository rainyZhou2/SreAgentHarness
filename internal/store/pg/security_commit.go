package pg

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/security"
)

type SecurityCommitGuard struct {
	Service *security.Service
}

func NewSecurityCommitGuard(service *security.Service) *SecurityCommitGuard {
	return &SecurityCommitGuard{Service: service}
}

func (g *SecurityCommitGuard) CheckCommit(ctx context.Context, tx pgx.Tx, lease domain.Lease, decisionID string) error {
	if g == nil || g.Service == nil {
		return &security.Error{Code: security.PolicyUnavailable, Message: "security commit guard is not configured"}
	}
	if decisionID == "" || lease.Intent == nil {
		return &security.Error{Code: security.InvalidRequest, Message: "side-effect commit requires an action decision"}
	}
	var requestJSON, decisionJSON []byte
	err := tx.QueryRow(ctx, `SELECT request_json,decision_json FROM security_decision_audit
		WHERE tenant_id=$1 AND decision_id=$2`, lease.TenantID, decisionID).Scan(&requestJSON, &decisionJSON)
	if errors.Is(err, pgx.ErrNoRows) {
		return &security.Error{Code: security.InvalidRequest, Message: "security decision audit was not found"}
	}
	if err != nil {
		return &security.Error{Code: security.PolicyUnavailable, Message: "security decision audit is unavailable", Err: err}
	}
	return g.Service.RecheckCommit(ctx, lease, decisionID, requestJSON, decisionJSON,
		approvalReader{db: tx, step: lease.StepID, actionHash: lease.Intent.ActionHash}, transactionRevocationReader{tx: tx})
}

type transactionRevocationReader struct {
	tx pgx.Tx
}

func (r transactionRevocationReader) Stamps(ctx context.Context, request security.Request) ([]security.RevocationStamp, error) {
	// Lock absent scopes too so a concurrent first revocation cannot pass
	// between this check and commit. Use the same order as action dispatch.
	if _, err := r.tx.Exec(ctx, `INSERT INTO security_revocation_scope (tenant_id,scope_type,scope_id,version,updated_at)
    SELECT $1, kind, id, 0, now()
    FROM (VALUES ('tenant',$1::text),('subject',$2::text),('work',$3::text),('run',$4::text)) AS scopes(kind,id)
    WHERE id<>'' ORDER BY kind,id ON CONFLICT (tenant_id,scope_type,scope_id) DO NOTHING`,
		request.TenantID, request.Subject, request.WorkID, request.RunID); err != nil {
		return nil, err
	}
	rows, err := r.tx.Query(ctx, `SELECT scope_type,scope_id,version FROM security_revocation_scope
		WHERE tenant_id=$1 AND ((scope_type='tenant' AND scope_id=$1) OR (scope_type='subject' AND scope_id=$2)
		OR (scope_type='work' AND scope_id=$3) OR (scope_type='run' AND scope_id=$4))
		ORDER BY scope_type,scope_id FOR SHARE`,
		request.TenantID, request.Subject, request.WorkID, request.RunID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var stamps []security.RevocationStamp
	for rows.Next() {
		var stamp security.RevocationStamp
		if err := rows.Scan(&stamp.Scope, &stamp.ScopeID, &stamp.Version); err != nil {
			return nil, err
		}
		stamps = append(stamps, stamp)
	}
	return stamps, rows.Err()
}

type SecurityApprovalVerifier struct {
	Pool *pgxpool.Pool
}

func (v SecurityApprovalVerifier) VerifyApproval(ctx context.Context, request security.Request, required int) error {
	if v.Pool == nil {
		return &security.Error{Code: security.PolicyUnavailable, Message: "approval grant reader is not configured"}
	}
	return (approvalReader{db: v.Pool}).VerifyApproval(ctx, request, required)
}

type approvalReader struct {
	db interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	}
	step, actionHash string
}

func (v approvalReader) VerifyApproval(ctx context.Context, r security.Request, required int) error {
	var approved bool
	err := v.db.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM approval_requests a
		JOIN approval_grants g ON g.tenant_id=a.tenant_id AND g.approval_request_id=a.id
		JOIN action_intents i ON i.tenant_id=a.tenant_id AND i.id=a.action_intent_id
		JOIN step_attempts consumed ON consumed.id=g.consumed_by_attempt_id AND consumed.step_id=i.step_id
		WHERE a.tenant_id=$1 AND a.action_intent_id=$2 AND a.status='CONSUMED'
		AND i.run_id=$3 AND i.input_hash=$4 AND g.action_hash=i.action_hash
		AND i.tool_name=$5 AND i.tool_version=$6 AND i.target=$7 AND i.risk_class=$8
		AND a.required_approvals>=$9 AND g.used_count>=1 AND g.expires_at>now()
		AND ($10='' OR i.step_id::text=$10) AND ($11='' OR i.action_hash=$11)
	)`, r.TenantID, r.ActionID, r.RunID, r.InputHash, r.Attributes["tool_name"], r.Attributes["tool_version"], r.ResourceRef,
		r.Risk, required, v.step, v.actionHash).Scan(&approved)
	if err != nil {
		return &security.Error{Code: security.PolicyUnavailable, Message: "approval grant is unavailable", Err: err}
	}
	if !approved {
		return &security.Error{Code: security.ApprovalRequired, Message: "a valid consumed approval grant is required"}
	}
	return nil
}
