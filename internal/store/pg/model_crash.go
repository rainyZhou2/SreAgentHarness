package pg

import (
	"context"
	"github.com/jackc/pgx/v5"
	gw "go-sre-harness/internal/gateway"
)

// The run lock also fences ClaimModelSend. Only a HELD attempt is proof that no send was authorized.
func recoverModelClaims(ctx context.Context, r *runTx, attempt string) (bool, error) {
	sc := gw.Scope{TenantID: r.run.TenantID, RunID: r.run.ID}
	rows, err := r.tx.Query(ctx, `SELECT h.attempt_id,q.id,h.price_rev,h.state
 FROM model_requests q JOIN model_request_attempts a ON a.tenant_id=q.tenant_id AND a.model_request_id=q.id
 JOIN model_budget_hold h ON h.tenant_id=a.tenant_id AND h.attempt_id=a.id
 WHERE q.tenant_id=$1 AND q.run_id=$2 AND q.step_attempt_id=$3 AND h.state<>'RELEASED'
 ORDER BY h.bill_day,h.attempt_id`, sc.TenantID, sc.RunID, attempt)
	if err != nil {
		return false, err
	}
	type lost struct {
		ID, Request, Price string
		State              gw.HoldState
	}
	claims, err := pgx.CollectRows(rows, pgx.RowToStructByPos[lost])
	if err != nil {
		return false, err
	}
	uncertain := false
	for _, claim := range claims {
		if claim.State != gw.Held {
			uncertain = true
			continue
		}
		if err := recordModelOutcome(ctx, r.tx, sc, gw.UnsentOnLeaseLoss(claim.ID, claim.Request, claim.Price)); err != nil {
			return false, err
		}
		if _, err := r.tx.Exec(ctx, `UPDATE model_requests SET status='FAILED',error_code=$3,finished_at=now()
  WHERE tenant_id=$1 AND id=$2 AND status='INFLIGHT'`, sc.TenantID, claim.Request, gw.ErrFenceLost); err != nil {
			return false, err
		}
	}
	return uncertain, nil
}
