package pg

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	gw "go-sre-harness/internal/gateway"
)

type modelBuckets struct {
	day, run gw.Balance
	date     time.Time
}

func (b *modelBuckets) lock(ctx context.Context, tx pgx.Tx, sc gw.Scope) error {
	const cols = "limit_micros,spent_micros,held_micros,frozen"
	if err := tx.QueryRow(ctx, `SELECT `+cols+` FROM model_budget_day WHERE tenant_id=$1 AND bill_day=$2 FOR UPDATE`, sc.TenantID, b.date).Scan(&b.day.Limit, &b.day.Spent, &b.day.Held, &b.day.Frozen); err != nil {
		return err
	}
	return tx.QueryRow(ctx, `SELECT `+cols+` FROM model_budget_run WHERE tenant_id=$1 AND run_id=$2 FOR UPDATE`, sc.TenantID, sc.RunID).Scan(&b.run.Limit, &b.run.Spent, &b.run.Held, &b.run.Frozen)
}

func (b modelBuckets) save(ctx context.Context, tx pgx.Tx, sc gw.Scope) error {
	if _, err := tx.Exec(ctx, `UPDATE model_budget_day SET spent_micros=$3,held_micros=$4,frozen=$5 WHERE tenant_id=$1 AND bill_day=$2`, sc.TenantID, b.date, b.day.Spent, b.day.Held, b.day.Frozen); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE model_budget_run SET spent_micros=$3,held_micros=$4,frozen=$5 WHERE tenant_id=$1 AND run_id=$2`, sc.TenantID, sc.RunID, b.run.Spent, b.run.Held, b.run.Frozen)
	return err
}

// Only the first writer imports legacy attempts. New writers always update the
// two counters and the effective usage revision in the same transaction.
func (b *modelBuckets) open(ctx context.Context, tx pgx.Tx, sc gw.Scope, r gw.Reservation) error {
	if err := tx.QueryRow(ctx, `SELECT (clock_timestamp() AT TIME ZONE 'UTC')::date`).Scan(&b.date); err != nil {
		return err
	}
	const legacy = `WITH opening AS (
 SELECT COALESCE(sum(COALESCE(u.reconciled_cost_micros,u.estimated_cost_micros)),0)::bigint AS cost,
 COALESCE(bool_or(u.usage_state IS NULL OR u.usage_state IN ('ESTIMATED','UNKNOWN')
 OR COALESCE(u.reconciled_cost_micros,u.estimated_cost_micros,-1)<0 OR u.pricing_version IN ('','unknown','self-hosted')),false) AS uncertain
 FROM model_request_attempts a JOIN model_requests q ON q.tenant_id=a.tenant_id AND q.id=a.model_request_id
 LEFT JOIN LATERAL (SELECT usage_state,reconciled_cost_micros,estimated_cost_micros,pricing_version FROM model_usage_ledger
 WHERE tenant_id=$1 AND model_attempt_id=a.id ORDER BY revision DESC LIMIT 1) u ON true
 WHERE a.tenant_id=$1 AND `
	day, err := tx.Exec(ctx, `INSERT INTO model_budget_day (tenant_id,bill_day,policy_rev,limit_micros)
 VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, sc.TenantID, b.date, r.PolicyRev, r.DailyLimit)
	if err != nil {
		return err
	}
	if day.RowsAffected() == 1 {
		if _, err := tx.Exec(ctx, legacy+`a.started_at>=($2::date::timestamp AT TIME ZONE 'UTC') AND a.started_at<(($2::date+1)::timestamp AT TIME ZONE 'UTC'))
  UPDATE model_budget_day SET opening_micros=cost,spent_micros=cost,frozen=uncertain AND limit_micros>0 FROM opening WHERE tenant_id=$1 AND bill_day=$2`, sc.TenantID, b.date); err != nil {
			return err
		}
	}
	run, err := tx.Exec(ctx, `INSERT INTO model_budget_run (tenant_id,run_id,policy_rev,limit_micros)
 VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, sc.TenantID, sc.RunID, r.PolicyRev, r.RunLimit)
	if err != nil {
		return err
	}
	if run.RowsAffected() == 1 {
		if _, err := tx.Exec(ctx, legacy+`q.run_id=$2)
  UPDATE model_budget_run SET opening_micros=cost,spent_micros=cost,frozen=uncertain AND limit_micros>0 FROM opening WHERE tenant_id=$1 AND run_id=$2`, sc.TenantID, sc.RunID); err != nil {
			return err
		}
	}
	return b.lock(ctx, tx, sc)
}

func (s *Store) ReserveModelAttempt(ctx context.Context, sc gw.Scope, r gw.Reservation) error {
	if err := r.Validate(); err != nil {
		return err
	}
	a, u := r.Attempt, r.Estimate
	return s.inKernelTx(ctx, func(tx pgx.Tx) error {
		root, err := s.lockLeased(ctx, tx, leaseOf(sc))
		if err != nil {
			return err
		}
		var b modelBuckets
		if err := b.open(ctx, tx, sc, r); err != nil {
			return err
		}
		var prev gw.PreviousAttempt
		err = tx.QueryRow(ctx, `SELECT h.attempt_id,h.request_digest,a.model_request_id,h.state,h.attempt_no
 FROM model_budget_hold h JOIN model_request_attempts a ON a.id=h.attempt_id AND a.tenant_id=h.tenant_id
 WHERE h.tenant_id=$1 AND h.logical_key=$2 ORDER BY h.attempt_no DESC LIMIT 1`, sc.TenantID, r.LogicalKey).
			Scan(&prev.ID, &prev.Digest, &prev.RequestID, &prev.State, &prev.Number)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		number, err := prev.NextNumber(r)
		if err != nil || number == 0 {
			return err
		}
		var prior int64
		var frozen bool
		if err := tx.QueryRow(ctx, `SELECT COALESCE(sum(held_micros),0)::bigint,COALESCE(bool_or(frozen),false)
  FROM model_budget_day WHERE tenant_id=$1 AND bill_day<>$2 AND (held_micros>0 OR frozen)`, sc.TenantID, b.date).Scan(&prior, &frozen); err != nil {
			return err
		}
		if frozen {
			return &gw.Error{Code: gw.ErrBudgetExceeded, Msg: "prior model billing day frozen"}
		}
		if err := b.day.Reserve(r.DailyLimit, u.CostMicros, prior); err != nil {
			return err
		}
		if err := b.run.Reserve(r.RunLimit, u.CostMicros, 0); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE model_requests SET status='INFLIGHT' WHERE tenant_id=$1 AND id=$2 AND run_id=$3 AND step_id=$4 AND step_attempt_id=$5 AND fence_token=$6 AND status IN ('QUEUED','INFLIGHT')`, sc.TenantID, a.ModelRequestID, sc.RunID, sc.StepID, sc.StepAttemptID, sc.FenceToken)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return &gw.Error{Code: gw.ErrFenceLost, Msg: "model request no longer active"}
		}
		if _, err = tx.Exec(ctx, `INSERT INTO model_request_attempts (id,tenant_id,model_request_id,attempt_no,provider_id,endpoint_id,resolved_model_id,resolved_model_version,route_reason,status,started_at)
   VALUES ($1,$2,$3,$4,$5,$6,$7,$8,COALESCE($9::jsonb,'{}'::jsonb),'PREPARED',clock_timestamp())`, a.ID, sc.TenantID, a.ModelRequestID, a.AttemptNo, a.ProviderID, a.EndpointID, a.ModelID, a.ModelVersion, a.RouteReason); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO model_budget_hold (tenant_id,attempt_id,run_id,bill_day,logical_key,attempt_no,request_digest,price_rev,upper_micros,state,reconcile_owner,next_check_at)
   VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'HELD',$10,now()+interval '5 minutes')`, sc.TenantID, a.ID, sc.RunID, b.date, r.LogicalKey, number, r.RequestDigest, u.PricingVersion, u.CostMicros, sc.WorkerID); err != nil {
			return err
		}
		if err := appendModelUsage(ctx, tx, sc.TenantID, u); err != nil {
			return err
		}
		if err := b.save(ctx, tx, sc); err != nil {
			return err
		}
		if err := root.event(ctx, "model.attempt_started", "worker", sc.WorkerID, nullable(sc.StepID), nullable(sc.StepAttemptID), map[string]any{
			"model_request_id": a.ModelRequestID, "attempt_id": a.ID, "attempt_no": a.AttemptNo, "endpoint": a.EndpointID, "model": a.ModelID, "upper_micros": u.CostMicros,
		}); err != nil {
			return err
		}
		return root.save(ctx)
	})
}

func (s *Store) ClaimModelSend(ctx context.Context, sc gw.Scope, a gw.AttemptRecord) error {
	return s.inKernelTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLeased(ctx, tx, leaseOf(sc)); err != nil {
			return err
		}
		if err := reserveProviderWindow(ctx, tx, sc, a); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE model_budget_hold h SET state='SENDING',version=h.version+1,updated_at=clock_timestamp()
   FROM model_request_attempts a JOIN model_requests q ON q.tenant_id=a.tenant_id AND q.id=a.model_request_id
   JOIN agent_runs r ON r.id=q.run_id AND r.tenant_id=q.tenant_id JOIN step_attempts t ON t.tenant_id=q.tenant_id AND t.id=q.step_attempt_id
   WHERE h.tenant_id=$1 AND h.attempt_id=$2 AND h.run_id=$3 AND h.state='HELD' AND h.version=1
   AND a.id=h.attempt_id AND a.tenant_id=h.tenant_id AND a.status='PREPARED' AND a.provider_id=$9 AND q.id=$4 AND q.run_id=h.run_id AND q.status='INFLIGHT'
   AND q.step_id=$5 AND q.step_attempt_id=$6 AND q.fence_token=$7 AND t.step_id=q.step_id AND t.run_id=q.run_id AND t.worker_id=$8 AND t.fence_token=$7 AND t.status='RUNNING'
   AND r.desired_state='RUNNING' AND r.lease_until>clock_timestamp() AND h.bill_day=(clock_timestamp() AT TIME ZONE 'UTC')::date`, sc.TenantID, a.ID, sc.RunID, a.ModelRequestID, sc.StepID, sc.StepAttemptID, sc.FenceToken, sc.WorkerID, a.ProviderID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return &gw.Error{Code: gw.ErrFenceLost, Msg: "model send right unavailable"}
		}
		_, err = tx.Exec(ctx, `UPDATE model_request_attempts SET status='SENT' WHERE tenant_id=$1 AND id=$2`, sc.TenantID, a.ID)
		return err
	})
}

func appendModelUsage(ctx context.Context, tx pgx.Tx, tenant string, u gw.UsageRecord) error {
	var in, out, cached, write, actual *int64
	if u.Usage != nil {
		in, out, cached, write = &u.Usage.InputTokens, &u.Usage.OutputTokens, &u.Usage.CachedInputTokens, &u.Usage.CacheWriteTokens
	}
	if u.State == gw.UsageReconciled {
		actual = &u.CostMicros
	}
	_, err := tx.Exec(ctx, `INSERT INTO model_usage_ledger (id,tenant_id,model_attempt_id,usage_state,revision,supersedes_id,
 input_tokens,output_tokens,cached_input_tokens,cache_write_tokens,pricing_version,estimated_cost_micros,reconciled_cost_micros)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, u.ID, tenant, u.AttemptID, u.State, u.Revision, nullable(u.SupersedesID), in, out, cached, write, u.PricingVersion, u.CostMicros, actual)
	return err
}

func (s *Store) RecordModelOutcome(ctx context.Context, sc gw.Scope, o gw.ModelOutcome) error {
	return s.inKernelTx(ctx, func(tx pgx.Tx) error { return recordModelOutcome(ctx, tx, sc, o) })
}

func recordModelOutcome(ctx context.Context, tx pgx.Tx, sc gw.Scope, o gw.ModelOutcome) error {
	result := o.Result
	var b modelBuckets
	if err := tx.QueryRow(ctx, `SELECT bill_day FROM model_budget_hold WHERE tenant_id=$1 AND attempt_id=$2 AND run_id=$3`, sc.TenantID, result.ID, sc.RunID).Scan(&b.date); err != nil {
		return err
	}
	if err := b.lock(ctx, tx, sc); err != nil {
		return err
	}
	var prev gw.BudgetHold
	var version int64
	var previousID, priceRev, providerReceipt string
	if err := tx.QueryRow(ctx, `SELECT h.state,h.upper_micros,COALESCE(h.actual_micros,0),h.usage_revision,COALESCE(h.receipt_digest,''),h.version,u.id,h.price_rev,COALESCE(a.provider_request_id,'')
  FROM model_budget_hold h JOIN model_request_attempts a ON a.id=h.attempt_id AND a.tenant_id=h.tenant_id
  JOIN model_usage_ledger u ON u.tenant_id=h.tenant_id AND u.model_attempt_id=h.attempt_id AND u.revision=h.usage_revision
  WHERE h.tenant_id=$1 AND h.attempt_id=$2 AND a.model_request_id=$3 AND h.run_id=$4 FOR UPDATE OF h`, sc.TenantID, result.ID, result.ModelRequestID, sc.RunID).
		Scan(&prev.State, &prev.Upper, &prev.Actual, &prev.Revision, &prev.ReceiptDigest, &version, &previousID, &priceRev, &providerReceipt); err != nil {
		return err
	}
	if priceRev != o.Usage.PricingVersion || providerReceipt != "" && providerReceipt != result.ProviderRequestID {
		return errors.New("model receipt identity mismatch")
	}
	next, err := prev.Next(o)
	if err != nil || next == prev {
		return err
	}
	for _, bucket := range []*gw.Balance{&b.day, &b.run} {
		if err := bucket.Apply(prev, next); err != nil {
			return err
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE model_budget_hold SET state=$3,actual_micros=CASE WHEN $3='SETTLED' THEN $4::bigint END,
  version=version+1,usage_revision=$5,receipt_digest=$6,updated_at=now(),next_check_at=CASE WHEN $3='UNKNOWN' THEN now()+interval '5 minutes' END
  WHERE tenant_id=$1 AND attempt_id=$2 AND version=$7 AND state=$8`, sc.TenantID, result.ID, next.State, next.Actual, next.Revision, next.ReceiptDigest, version, prev.State)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("model settlement version changed")
	}
	u := o.Usage
	if u.SupersedesID != "" && u.SupersedesID != previousID {
		return errors.New("model usage revision mismatch")
	}
	u.SupersedesID = previousID
	if err := appendModelUsage(ctx, tx, sc.TenantID, u); err != nil {
		return err
	}
	if err := b.save(ctx, tx, sc); err != nil {
		return err
	}
	if u.State == gw.UsageReconciled {
		_, err = tx.Exec(ctx, `UPDATE model_request_attempts SET provider_request_id=$3 WHERE tenant_id=$1 AND id=$2`, sc.TenantID, result.ID, result.ProviderRequestID)
	} else {
		_, err = tx.Exec(ctx, `UPDATE model_request_attempts SET status=$2,provider_request_id=$3,response_ref=$4,
   finish_reason=$5,error_code=$6,ttft_ms=$7,ended_at=now() WHERE id=$1 AND tenant_id=$8`,
			result.ID, result.Status, nullable(result.ProviderRequestID), nullable(result.ResponseRef), nullable(result.FinishReason), nullable(result.ErrorCode), result.TTFT.Milliseconds(), sc.TenantID)
	}
	return err
}
