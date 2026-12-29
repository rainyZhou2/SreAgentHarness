package pg

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	gw "go-sre-harness/internal/gateway"
)

func reserveProviderWindow(ctx context.Context, tx pgx.Tx, sc gw.Scope, attempt gw.AttemptRecord) error {
	var limit gw.ProviderLimit
	var prev *time.Time
	err := tx.QueryRow(ctx, `SELECT rpm,tpm,critical_rpm,critical_tpm,last_admission
 FROM model_provider_limits WHERE provider_id=$1 FOR UPDATE`, attempt.ProviderID).Scan(&limit.Requests, &limit.Tokens, &limit.ReservedRequests, &limit.ReservedTokens, &prev)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var now time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return err
	}
	if prev != nil && now.Before(*prev) {
		return &gw.Error{Code: gw.ErrRateLimited, Msg: "provider quota clock regressed"}
	}
	// Keep the entire oldest second so partial seconds cannot open a burst at the boundary.
	var used gw.ProviderUsage
	var critical bool
	err = tx.QueryRow(ctx, `SELECT COALESCE(sum(requests),0)::bigint,COALESCE(sum(tokens),0)::bigint,
 COALESCE(sum(normal_requests),0)::bigint,COALESCE(sum(normal_tokens),0)::bigint,
 EXISTS(SELECT 1 FROM work_run_links l JOIN agent_works w ON w.tenant_id=l.tenant_id AND w.id=l.work_id AND w.generation=l.generation
 WHERE l.tenant_id=$3 AND l.run_id=$4 AND l.role='owner' AND w.queue='critical-mitigation' AND w.status IN ('ACTIVE','WAITING','VERIFYING'))
 FROM model_provider_seconds WHERE provider_id=$1 AND epoch_second>=$2`, attempt.ProviderID, now.Unix()-60, sc.TenantID, sc.RunID).Scan(&used.Requests, &used.Tokens, &used.NormalRequests, &used.NormalTokens, &critical)
	if err != nil {
		return err
	}
	if !limit.Allows(used, attempt.TokenUpper, critical) {
		return &gw.Error{Code: gw.ErrRateLimited, Msg: "provider capacity exhausted or unbounded request", Delivery: gw.NotSent}
	}
	normal := int64(1)
	if critical {
		normal = 0
	}
	_, err = tx.Exec(ctx, `INSERT INTO model_provider_seconds AS s(provider_id,epoch_second,requests,tokens,normal_requests,normal_tokens)
 VALUES ($1,$2,1,$3,$4,$5) ON CONFLICT (provider_id,slot) DO UPDATE SET
 epoch_second=EXCLUDED.epoch_second,
 requests=1+CASE WHEN s.epoch_second=$2 THEN s.requests ELSE 0 END,
 tokens=EXCLUDED.tokens+CASE WHEN s.epoch_second=$2 THEN s.tokens ELSE 0 END,
 normal_requests=EXCLUDED.normal_requests+CASE WHEN s.epoch_second=$2 THEN s.normal_requests ELSE 0 END,
 normal_tokens=EXCLUDED.normal_tokens+CASE WHEN s.epoch_second=$2 THEN s.normal_tokens ELSE 0 END`, attempt.ProviderID, now.Unix(), attempt.TokenUpper, normal, normal*attempt.TokenUpper)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE model_provider_limits SET last_admission=$2 WHERE provider_id=$1`, attempt.ProviderID, now)
	return err
}
