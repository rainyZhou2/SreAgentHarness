package pg

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"go-sre-harness/internal/billing"
	gw "go-sre-harness/internal/gateway"
	"go-sre-harness/internal/store"
)

func (s *Store) ReadBillingAttempts(ctx context.Context, tenant string, attempts []string) (map[string]billing.Attempt, error) {
	if tenant == "" || store.Tenant(ctx) != tenant || len(attempts) == 0 || len(attempts) > billing.MaxEntries {
		return nil, errors.New("invalid billing lookup")
	}
	ids := make([]uuid.UUID, len(attempts))
	for i, id := range attempts {
		parsed, err := uuid.Parse(id)
		if err != nil {
			return nil, errors.New("invalid attempt ID")
		}
		ids[i] = parsed
	}
	rows, err := s.pool.Query(ctx, `SELECT h.attempt_id,h.run_id,a.model_request_id,a.provider_id,COALESCE(a.provider_request_id,''),h.price_rev,h.request_digest,
	h.state,h.upper_micros,COALESCE(h.actual_micros,0),h.usage_revision,COALESCE(h.receipt_digest,''),
	u.id,u.usage_state,u.input_tokens,u.output_tokens,u.cached_input_tokens,u.cache_write_tokens
	FROM model_budget_hold h JOIN model_request_attempts a ON a.tenant_id=h.tenant_id AND a.id=h.attempt_id
	JOIN model_usage_ledger u ON u.tenant_id=h.tenant_id AND u.model_attempt_id=h.attempt_id AND u.revision=h.usage_revision
	WHERE h.tenant_id=$1 AND h.attempt_id=ANY($2::uuid[])`, tenant, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]billing.Attempt, len(ids))
	for rows.Next() {
		var id string
		var a billing.Attempt
		var in, output, cache, write *int64
		err := rows.Scan(&id, &a.RunID, &a.RequestID, &a.Provider, &a.ProviderRequestID, &a.Price, &a.Digest,
			&a.Hold.State, &a.Hold.Upper, &a.Hold.Actual, &a.Hold.Revision, &a.Hold.ReceiptDigest,
			&a.UsageID, &a.UsageState, &in, &output, &cache, &write)
		if err != nil {
			return nil, err
		}
		if in != nil || output != nil || cache != nil || write != nil {
			if in == nil || output == nil || cache == nil || write == nil {
				return nil, errors.New("incomplete billing token counters")
			}
			a.Usage = &gw.Usage{InputTokens: *in, OutputTokens: *output, CachedInputTokens: *cache, CacheWriteTokens: *write}
		}
		out[id] = a
	}
	return out, rows.Err()
}
