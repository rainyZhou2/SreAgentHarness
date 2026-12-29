package localstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"go-sre-harness/internal/domain"
	gw "go-sre-harness/internal/gateway"
)

func migrateModelBudget(ctx context.Context, tx *sql.Tx, _ string) error {
	_, err := tx.ExecContext(ctx, `
 CREATE TABLE IF NOT EXISTS model_budget_balance(
 tenant_id TEXT NOT NULL,kind TEXT NOT NULL CHECK(kind IN ('day','run')),bucket TEXT NOT NULL,
 policy_rev TEXT NOT NULL,limit_micros INTEGER NOT NULL CHECK(limit_micros>=0),
 opening_micros INTEGER NOT NULL CHECK(opening_micros>=0),spent_micros INTEGER NOT NULL CHECK(spent_micros>=0),
 held_micros INTEGER NOT NULL CHECK(held_micros>=0),frozen INTEGER NOT NULL,
 PRIMARY KEY(tenant_id,kind,bucket));
 CREATE INDEX IF NOT EXISTS model_prior_balance ON model_budget_balance(tenant_id,bucket) WHERE kind='day' AND (held_micros>0 OR frozen);
 CREATE TABLE IF NOT EXISTS model_budget_hold(
 tenant_id TEXT NOT NULL,attempt_id TEXT NOT NULL,request_id TEXT NOT NULL,run_id TEXT NOT NULL,
 bill_day TEXT NOT NULL,logical_key TEXT NOT NULL,attempt_no INTEGER NOT NULL CHECK(attempt_no>0),
 request_digest TEXT NOT NULL,price_rev TEXT NOT NULL,upper_micros INTEGER NOT NULL CHECK(upper_micros>=0),
 actual_micros INTEGER CHECK(actual_micros>=0),state TEXT NOT NULL CHECK(state IN ('HELD','SENDING','UNKNOWN','RELEASED','SETTLED')),
 version INTEGER NOT NULL DEFAULT 1,usage_revision INTEGER NOT NULL DEFAULT 1,receipt_digest TEXT NOT NULL DEFAULT '',
 reconcile_owner TEXT NOT NULL,next_check_at TEXT,updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
 PRIMARY KEY(tenant_id,attempt_id),UNIQUE(tenant_id,logical_key,attempt_no),UNIQUE(tenant_id,request_id,attempt_no),
 CHECK ((state='SETTLED')=(actual_micros IS NOT NULL)));
 CREATE INDEX IF NOT EXISTS model_budget_pending ON model_budget_hold(tenant_id,next_check_at) WHERE next_check_at IS NOT NULL;
 CREATE TABLE IF NOT EXISTS model_usage_ledger(
 tenant_id TEXT NOT NULL,attempt_id TEXT NOT NULL,revision INTEGER NOT NULL CHECK(revision>0),usage_id TEXT NOT NULL UNIQUE,
 payload BLOB NOT NULL,PRIMARY KEY(tenant_id,attempt_id,revision),
 FOREIGN KEY(tenant_id,attempt_id) REFERENCES model_budget_hold(tenant_id,attempt_id));`)
	return err
}

func (s *Store) withModelTx(ctx context.Context, sc gw.Scope, id string, requireLease bool, mutate func(context.Context, *sql.Tx, *modelReqRec) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		s.buf.check = func(ctx context.Context, tx *sql.Tx) error {
			var raw []byte
			if err := tx.QueryRowContext(ctx, `SELECT data FROM objects WHERE kind='modelreq' AND id=? AND parent=?`, id, sc.RunID).Scan(&raw); err != nil {
				return err
			}
			var req modelReqRec
			if err := json.Unmarshal(raw, &req); err != nil {
				return err
			}
			if req.TenantID != sc.TenantID || req.RunID != sc.RunID {
				return domain.ErrNotFound
			}
			if requireLease {
				a := s.attempts[sc.StepAttemptID]
				run, err := s.leasedRunLocked(domain.Lease{TenantID: sc.TenantID, RunID: sc.RunID, StepID: sc.StepID, AttemptID: sc.StepAttemptID, WorkerID: sc.WorkerID, FenceToken: sc.FenceToken, ContextSnapshotID: sc.ContextSnapshotID, AttemptNo: a.AttemptNo, IdempotencyKey: a.IdempotencyKey})
				if err != nil || run.DesiredState != domain.DesiredRunning || req.StepID != sc.StepID || req.StepAttemptID != sc.StepAttemptID || req.FenceToken != sc.FenceToken || (req.Status != "QUEUED" && req.Status != "INFLIGHT") {
					return &gw.Error{Code: gw.ErrFenceLost, Msg: "model step lease lost"}
				}
			}
			if err := mutate(ctx, tx, &req); err != nil {
				return err
			}
			s.saveModelReq(req)
			return s.buf.err
		}
		return nil
	})
}

type budgetBucket struct {
	kind, key string
	gw.Balance
}

func (b *budgetBucket) load(ctx context.Context, tx *sql.Tx, tenant string, r *gw.Reservation, limit int64) error {
	err := tx.QueryRowContext(ctx, `SELECT limit_micros,spent_micros,held_micros,frozen FROM model_budget_balance WHERE tenant_id=? AND kind=? AND bucket=?`, tenant, b.kind, b.key).Scan(&b.Limit, &b.Spent, &b.Held, &b.Frozen)
	if !errors.Is(err, sql.ErrNoRows) || r == nil {
		return err
	}
	b.Limit = limit
	query := `SELECT COALESCE(sum(json_extract(a.value,'$.cost_micros')),0),COALESCE(max(json_extract(a.value,'$.ended_at') IS NULL),0)
 FROM objects m,json_each(m.data,'$.attempts') a WHERE m.kind='modelreq' AND json_extract(m.data,'$.tenant_id')=? AND `
	if b.kind == "run" {
		query += "m.parent=?"
	} else {
		query += "substr(json_extract(a.value,'$.started_at'),1,10)=?"
	}
	var pending bool
	if err := tx.QueryRowContext(ctx, query, tenant, b.key).Scan(&b.Spent, &pending); err != nil {
		return err
	}
	b.Frozen = pending && limit > 0
	_, err = tx.ExecContext(ctx, `INSERT INTO model_budget_balance (tenant_id,kind,bucket,policy_rev,limit_micros,opening_micros,spent_micros,held_micros,frozen)
 VALUES (?,?,?,?,?,?,?,0,?)`, tenant, b.kind, b.key, r.PolicyRev, b.Limit, b.Spent, b.Spent, b.Frozen)
	return err
}

func (b budgetBucket) save(ctx context.Context, tx *sql.Tx, tenant string) error {
	_, err := tx.ExecContext(ctx, `UPDATE model_budget_balance SET spent_micros=?,held_micros=?,frozen=? WHERE tenant_id=? AND kind=? AND bucket=?`, b.Spent, b.Held, b.Frozen, tenant, b.kind, b.key)
	return err
}

func appendLocalUsage(ctx context.Context, tx *sql.Tx, tenant string, u gw.UsageRecord, a *modelAttemptRec) error {
	data, err := json.Marshal(u)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO model_usage_ledger(tenant_id,attempt_id,revision,usage_id,payload) VALUES(?,?,?,?,?)`, tenant, u.AttemptID, u.Revision, u.ID, data); err != nil {
		return err
	}
	a.CostMicros, a.UsageState = u.CostMicros, u.State
	if u.Usage != nil {
		a.InputTokens, a.OutputTokens, a.CachedTokens = u.Usage.InputTokens, u.Usage.OutputTokens, u.Usage.CachedInputTokens
	} else if u.State == gw.UsageUnknown {
		a.InputTokens, a.OutputTokens, a.CachedTokens = 0, 0, 0
	}
	return nil
}

func (s *Store) ReserveModelAttempt(ctx context.Context, sc gw.Scope, r gw.Reservation) error {
	if err := r.Validate(); err != nil {
		return err
	}
	att, u := r.Attempt, r.Estimate
	return s.withModelTx(ctx, sc, att.ModelRequestID, true, func(ctx context.Context, tx *sql.Tx, req *modelReqRec) error {
		var prev gw.PreviousAttempt
		err := tx.QueryRowContext(ctx, `SELECT attempt_id,request_id,request_digest,state,attempt_no FROM model_budget_hold
 WHERE tenant_id=? AND logical_key=? ORDER BY attempt_no DESC LIMIT 1`, sc.TenantID, r.LogicalKey).
			Scan(&prev.ID, &prev.RequestID, &prev.Digest, &prev.State, &prev.Number)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		number, err := prev.NextNumber(r)
		if err != nil || number == 0 {
			return err
		}
		start := now()
		day := budgetBucket{kind: "day", key: start.Format(time.DateOnly)}
		run := budgetBucket{kind: "run", key: sc.RunID}
		var prior int64
		var frozen bool
		if err = tx.QueryRowContext(ctx, `SELECT COALESCE(sum(held_micros),0),COALESCE(max(frozen),0) FROM model_budget_balance WHERE tenant_id=? AND kind='day' AND bucket<>? AND (held_micros>0 OR frozen)`, sc.TenantID, day.key).Scan(&prior, &frozen); err != nil {
			return err
		}
		if frozen {
			return &gw.Error{Code: gw.ErrBudgetExceeded, Msg: "prior model billing day frozen"}
		}
		for _, b := range []*budgetBucket{&day, &run} {
			limit := r.DailyLimit
			if b == &run {
				limit, prior = r.RunLimit, 0
			}
			if err := b.load(ctx, tx, sc.TenantID, &r, limit); err != nil {
				return err
			}
			if err := b.Reserve(limit, u.CostMicros, prior); err != nil {
				return err
			}
			if err := b.save(ctx, tx, sc.TenantID); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO model_budget_hold(tenant_id,attempt_id,request_id,run_id,bill_day,logical_key,attempt_no,request_digest,price_rev,upper_micros,state,reconcile_owner,next_check_at)
   VALUES(?,?,?,?,?,?,?,?,?,?,'HELD',?,datetime('now','+5 minutes'))`, sc.TenantID, att.ID, req.ID, sc.RunID, day.key, r.LogicalKey, number, r.RequestDigest, u.PricingVersion, u.CostMicros, sc.WorkerID); err != nil {
			return err
		}
		a := modelAttemptRec{ID: att.ID, AttemptNo: att.AttemptNo, EndpointID: att.EndpointID, Model: att.ModelID, Status: "PREPARED", StartedAt: start}
		if err := appendLocalUsage(ctx, tx, sc.TenantID, u, &a); err != nil {
			return err
		}
		req.Attempts = append(req.Attempts, a)
		req.Status = "INFLIGHT"
		return nil
	})
}

func (s *Store) ClaimModelSend(ctx context.Context, sc gw.Scope, att gw.AttemptRecord) error {
	return s.withModelTx(ctx, sc, att.ModelRequestID, true, func(ctx context.Context, tx *sql.Tx, req *modelReqRec) error {
		res, err := tx.ExecContext(ctx, `UPDATE model_budget_hold SET state='SENDING',version=version+1,updated_at=CURRENT_TIMESTAMP
   WHERE tenant_id=? AND run_id=? AND request_id=? AND attempt_id=? AND state='HELD' AND version=1 AND bill_day=date('now')`, sc.TenantID, sc.RunID, req.ID, att.ID)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return &gw.Error{Code: gw.ErrFenceLost, Msg: "model send right unavailable"}
		}
		for i := range req.Attempts {
			a := &req.Attempts[i]
			if a.ID == att.ID && a.Status == "PREPARED" {
				a.Status = "SENT"
				return nil
			}
		}
		return domain.ErrNotFound
	})
}

func (s *Store) RecordModelOutcome(ctx context.Context, sc gw.Scope, o gw.ModelOutcome) error {
	result, u := o.Result, o.Usage
	return s.withModelTx(ctx, sc, result.ModelRequestID, false, func(ctx context.Context, tx *sql.Tx, req *modelReqRec) error {
		var a *modelAttemptRec
		for i := range req.Attempts {
			if req.Attempts[i].ID == result.ID {
				a = &req.Attempts[i]
				break
			}
		}
		if a == nil {
			return domain.ErrNotFound
		}
		var prev gw.BudgetHold
		var date, previousID, priceRev string
		var version int64
		if err := tx.QueryRowContext(ctx, `SELECT h.bill_day,h.state,h.upper_micros,COALESCE(h.actual_micros,0),h.usage_revision,h.receipt_digest,h.version,h.price_rev,u.usage_id
   FROM model_budget_hold h JOIN model_usage_ledger u ON u.tenant_id=h.tenant_id AND u.attempt_id=h.attempt_id AND u.revision=h.usage_revision
   WHERE h.tenant_id=? AND h.attempt_id=? AND h.request_id=? AND h.run_id=?`, sc.TenantID, a.ID, req.ID, sc.RunID).Scan(&date, &prev.State, &prev.Upper, &prev.Actual, &prev.Revision, &prev.ReceiptDigest, &version, &priceRev, &previousID); err != nil {
			return err
		}
		if priceRev != u.PricingVersion || a.ProviderRequestID != "" && a.ProviderRequestID != result.ProviderRequestID {
			return errors.New("model receipt identity mismatch")
		}
		next, err := prev.Next(o)
		if err != nil || next == prev {
			return err
		}
		if u.SupersedesID != "" && u.SupersedesID != previousID {
			return errors.New("model usage revision mismatch")
		}
		u.SupersedesID = previousID
		for _, b := range []budgetBucket{{kind: "day", key: date}, {kind: "run", key: sc.RunID}} {
			if err := b.load(ctx, tx, sc.TenantID, nil, 0); err != nil {
				return err
			}
			if err := b.Apply(prev, next); err != nil {
				return err
			}
			if err := b.save(ctx, tx, sc.TenantID); err != nil {
				return err
			}
		}
		res, err := tx.ExecContext(ctx, `UPDATE model_budget_hold SET state=?,actual_micros=CASE WHEN ?='SETTLED' THEN ? END,version=version+1,
    usage_revision=?,receipt_digest=?,updated_at=CURRENT_TIMESTAMP,next_check_at=CASE WHEN ?='UNKNOWN' THEN datetime('now','+5 minutes') END
    WHERE tenant_id=? AND attempt_id=? AND version=? AND state=?`, next.State, next.State, next.Actual, next.Revision, next.ReceiptDigest, next.State, sc.TenantID, a.ID, version, prev.State)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return errors.New("model settlement version changed")
		}
		a.ProviderRequestID = result.ProviderRequestID
		if u.State != gw.UsageReconciled {
			a.Status, a.ResponseRef, a.FinishReason, a.ErrorCode = result.Status, result.ResponseRef, result.FinishReason, result.ErrorCode
			a.TTFTms = result.TTFT.Milliseconds()
			end := now()
			a.EndedAt = &end
		}
		return appendLocalUsage(ctx, tx, sc.TenantID, u, a)
	})
}
