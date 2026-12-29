package cpsql

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/governance"
	"go-sre-harness/internal/quota"
	"go-sre-harness/internal/security"
)

var _ action.ClaimedDispatchStore = (*Store)(nil)

func (s *Store) RejectDispatch(ctx context.Context, record action.Record, version int64, authority action.WorkAuthority) (action.Record, error) {
	if record.State != action.StateRejected {
		return record, action.ErrInvalidState
	}
	return s.updateAction(ctx, record, version, &action.DispatchClaim{Authority: &authority}, 0)
}

func (s *Store) ClaimDispatch(ctx context.Context, record action.Record, version int64, claim action.DispatchClaim) (action.Record, error) {
	if record.State != action.StateDispatched {
		return record, action.ErrInvalidState
	}
	out, err := s.updateAction(ctx, record, version, &claim, 0)
	if errors.Is(err, quota.ErrExhausted) {
		if qerr := s.queueCapacity(ctx, record); qerr != nil {
			return out, qerr
		}
	}
	return out, err
}

func (s *Store) actionSecurityTier() governance.Tier {
	switch s.ActionSecurityTier {
	case governance.TierLocal, governance.TierStaging:
		return s.ActionSecurityTier
	default:
		return governance.TierProduction
	}
}

func (s *Store) claimActionDispatch(ctx context.Context, tx *sql.Tx, stored, dispatch action.Record, claim *action.DispatchClaim, preauthorized bool) error {
	protected := s.RequireActionAuthorization && stored.Risk.HasSideEffects()
	production := protected && s.actionSecurityTier() == governance.TierProduction
	if protected && (claim == nil || claim.DecisionID == "" || stored.LockKey() != dispatch.LockKey()) {
		return fmt.Errorf("%w: dispatch requires a bound authorization and matching target", action.ErrPrecondition)
	}
	if production && stored.TargetUID == "" {
		return fmt.Errorf("%w: production dispatch requires a bound authorization and stable target identity", action.ErrPrecondition)
	}
	if claim == nil {
		return nil
	}
	now := s.now()
	preauthorized = claim.Preauthorized && preauthorized
	for _, ap := range stored.ApprovalLog {
		if ap.Recommendation == nil {
			continue
		}
		proof := ap.Recommendation
		if !preauthorized || ap.Decision != "preauthorized" || ap.IntentHash != stored.IntentHash || proof.Digest == "" || proof.Samples < 3 || len(proof.Revisions) != 3 {
			return fmt.Errorf("%w: invalid reviewed authorization", action.ErrPrecondition)
		}
		for _, id := range slices.Sorted(maps.Keys(proof.Revisions)) {
			root, err := s.lockWork(ctx, tx, stored.TenantID, id)
			if err != nil {
				return err
			}
			if !root.Status.Terminal() || root.LastSeq != proof.Revisions[id] {
				return fmt.Errorf("%w: reviewed history changed", action.ErrPrecondition)
			}
		}
	}
	required := max(stored.Approvals, claim.RequiredApprovals)
	if production {
		required = max(required, 1)
	}
	if !claim.LockUntil.After(now) {
		return fmt.Errorf("%w: dispatch reservation expired", action.ErrPrecondition)
	}

	if stored.TargetUID != "" && s.d == Postgres {
		key := cpkit.MustHash([]string{"action-resource", stored.TenantID, stored.TargetUID})
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, key); err != nil {
			return err
		}
	}
	var holder string
	err := tx.QueryRowContext(ctx, s.q(`INSERT INTO action_target_locks (tenant_id,target_ref,action_id,expires_at)
		VALUES (?,?,?,?) ON CONFLICT (tenant_id,target_ref) DO UPDATE
		SET action_id=excluded.action_id, expires_at=excluded.expires_at
		WHERE action_target_locks.action_id=excluded.action_id OR action_target_locks.expires_at<=?
		RETURNING action_id`), stored.TenantID, dispatch.LockKey(), stored.ID, s.t(claim.LockUntil), s.t(now)).Scan(&holder)
	if errors.Is(err, sql.ErrNoRows) {
		return action.ErrTargetBusy
	}
	if err != nil {
		return err
	}

	refs := append(slices.Clone(claim.TargetRefs), stored.TargetRef, dispatch.LockKey())
	places := placeholders(len(refs))
	args := append([]any{stored.TenantID, stored.ID}, anys(refs)...)
	args = append(args, anys(refs)...)
	target := "(target_ref IN (" + places + ") OR " + s.actionRecordField("lock_ref") + " IN (" + places + ")"
	if stored.TargetUID != "" {
		target += " OR " + s.actionRecordField("target_uid") + "=?"
		args = append(args, stored.TargetUID)
	}
	target += ")"
	var openID, state string
	err = tx.QueryRowContext(ctx, s.q(`SELECT id,state FROM work_actions WHERE tenant_id=? AND id<>?
		AND state IN ('DISPATCHED','EFFECT_UNKNOWN','MANUAL_RECOVERY','APPLIED','VERIFYING') AND `+target+`
		ORDER BY updated_at LIMIT 1`), args...).Scan(&openID, &state)
	if err == nil {
		return fmt.Errorf("%w: action %s is %s", action.ErrTargetBusy, openID, state)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if s.d == Postgres && len(claim.KernelTargets) != 0 {
		var busy bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM external_tool_effects
			WHERE tenant_id=$1 AND target=ANY($2) AND state IN ('PREPARED','DISPATCHED','UNKNOWN'))`,
			stored.TenantID, claim.KernelTargets).Scan(&busy); err != nil {
			return err
		}
		if busy {
			return action.ErrPendingEffect
		}
	}
	now = s.now()
	if !claim.LockUntil.After(now) || (dispatch.DispatchDeadline != nil && !dispatch.DispatchDeadline.After(now)) {
		return fmt.Errorf("%w: dispatch reservation expired", action.ErrPrecondition)
	}
	if claim.DecisionID != "" {
		if err := s.verifyActionAuthorization(ctx, tx, stored, claim.DecisionID, required, preauthorized,
			claim.DistinctApprover || production, now); err != nil {
			var decisionError *security.Error
			if errors.As(err, &decisionError) && decisionError.Code != security.PolicyUnavailable {
				return fmt.Errorf("%w: %w", action.ErrPrecondition, err)
			}
			return err
		}
	} else if !stored.ApprovalsSatisfied(required, preauthorized, claim.DistinctApprover, nil, now) {
		return fmt.Errorf("%w: current policy requires a valid approval quorum", action.ErrPrecondition)
	}
	return nil
}

func (s *Store) actionRecordField(field string) string {
	if s.d == Postgres {
		return "record->>'" + field + "'"
	}
	return "json_extract(record,'$." + field + "')"
}

func (s *Store) verifyActionAuthorization(ctx context.Context, tx *sql.Tx, record action.Record, id string,
	required int, preauthorized, distinct bool, now time.Time) error {
	var requestJSON, decisionJSON jb
	err := tx.QueryRowContext(ctx, s.q(`SELECT request_json,decision_json FROM security_decision_audit
		WHERE tenant_id=? AND decision_id=?`), record.TenantID, id).Scan(&requestJSON, &decisionJSON)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return &security.Error{Code: security.InvalidRequest, Message: "action authorization audit is missing"}
		}
		return err
	}
	var request security.Request
	var decision security.PolicyDecision
	if err := json.Unmarshal(requestJSON, &request); err != nil {
		return err
	}
	if err := json.Unmarshal(decisionJSON, &decision); err != nil {
		return err
	}
	subject := record.ProposedBy
	if subject == "" {
		subject = record.ActorScope
	}
	tier := s.actionSecurityTier()
	if decision.DecisionID != id || !security.Mode(decision.Mode).Valid() || (tier == governance.TierProduction && decision.Mode != string(security.ModeEnforce)) ||
		request.Operation != security.ToolExecute || request.Environment != string(tier) ||
		request.TenantID != record.TenantID || request.Subject != subject || request.ResourceRef != record.LockKey() ||
		request.Risk != string(record.Risk) || request.WorkID != record.WorkID || request.RunID != record.RunID ||
		request.ActionID != record.ID || request.InputHash != record.ArgsHash ||
		request.Attributes["tool_name"] != "action:"+record.ActionName ||
		request.Attributes["tool_version"] != record.ActionVersion || request.Attributes["tool_source"] != "action" ||
		request.Attributes["action_intent_hash"] != record.IntentHash {
		return &security.Error{Code: security.InvalidRequest, Message: "authorization is not bound to this action"}
	}
	stamps, revoked, err := s.lockActionRevocations(ctx, tx, request, record, now)
	if err != nil {
		return err
	}
	now = s.now()
	service := security.Service{Mode: security.Mode(decision.Mode), Now: s.Clock,
		Approvals: actionApprovalCheck{record, preauthorized, distinct, revoked, now}}
	if err := service.RecheckUsing(ctx, request, decision, stamps); err != nil {
		return err
	}
	if !record.ApprovalsSatisfied(max(required, decision.RequiredApprovals), preauthorized, distinct, revoked, now) {
		return &security.Error{Code: security.ApprovalRequired, Message: "current action approval quorum is not met"}
	}
	return nil
}

type actionApprovalCheck struct {
	record                  action.Record
	preauthorized, distinct bool
	revoked                 map[string]bool
	now                     time.Time
}

func (a actionApprovalCheck) VerifyApproval(_ context.Context, _ security.Request, required int) error {
	if !a.record.ApprovalsSatisfied(required, a.preauthorized, a.distinct, a.revoked, a.now) {
		return &security.Error{Code: security.ApprovalRequired, Message: "action approvals are no longer valid"}
	}
	return nil
}

type lockedRevocationStamps []security.RevocationStamp

func (r lockedRevocationStamps) Stamps(context.Context, security.Request) ([]security.RevocationStamp, error) {
	return r, nil
}

func (s *Store) lockActionRevocations(ctx context.Context, tx *sql.Tx, req security.Request,
	record action.Record, now time.Time) (lockedRevocationStamps, map[string]bool, error) {
	var approvers []string
	for _, approval := range record.ApprovalLog {
		if approval.Decision != "preauthorized" {
			approvers = append(approvers, approval.ApproverID)
		}
	}
	return s.lockRevocations(ctx, tx, req, approvers, now)
}

func (s *Store) lockRevocations(ctx context.Context, tx *sql.Tx, req security.Request, approvers []string, now time.Time) (lockedRevocationStamps, map[string]bool, error) {
	type scope struct{ kind, id string }
	scopes := map[scope]bool{
		{"tenant", req.TenantID}: true,
		{"subject", req.Subject}: true,
	}
	if req.WorkID != "" {
		scopes[scope{"work", req.WorkID}] = true
	}
	if req.RunID != "" {
		scopes[scope{"run", req.RunID}] = true
	}
	for _, id := range approvers {
		if id != "" && id != req.Subject {
			scopes[scope{"subject", id}] = false
		}
	}
	keys := make([]scope, 0, len(scopes))
	for key := range scopes {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b scope) int {
		if a.kind != b.kind {
			return cmp.Compare(a.kind, b.kind)
		}
		return cmp.Compare(a.id, b.id)
	})
	revoked := make(map[string]bool)
	var stamps lockedRevocationStamps
	for _, key := range keys {
		if _, err := tx.ExecContext(ctx, s.q(`INSERT INTO security_revocation_scope
			(tenant_id,scope_type,scope_id,version,updated_at) VALUES (?,?,?,0,?)
			ON CONFLICT (tenant_id,scope_type,scope_id) DO NOTHING`), req.TenantID, key.kind, key.id, s.t(now)); err != nil {
			return nil, nil, err
		}
		var version int64
		if err := tx.QueryRowContext(ctx, s.q(`SELECT version FROM security_revocation_scope
			WHERE tenant_id=? AND scope_type=? AND scope_id=?`+s.forUpdate()), req.TenantID, key.kind, key.id).Scan(&version); err != nil {
			return nil, nil, err
		}
		if scopes[key] {
			stamps = append(stamps, security.RevocationStamp{Scope: key.kind, ScopeID: key.id, Version: version})
		}
		if key.kind == "subject" && version > 0 {
			revoked[key.id] = true
		}
	}
	return stamps, revoked, nil
}
