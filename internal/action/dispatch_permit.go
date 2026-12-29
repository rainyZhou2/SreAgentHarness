package action

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

type DispatchPermit struct {
	Region         string     `json:"region,omitempty"`
	Epoch          int64      `json:"epoch"`
	ExpiresAt      *time.Time `json:"expires_at,omitempty"`
	BuildSHA       string     `json:"build_sha,omitempty"`
	EvidenceDigest string     `json:"evidence_digest,omitempty"`
}

// FencedExecutor must check the current grant at target admission, not just before the RPC.
type FencedExecutor interface {
	Executor
	ExecuteFenced(context.Context, Plan, string, DispatchPermit) (json.RawMessage, error)
}

type sendGuard interface {
	CheckSend(context.Context, Record, *WorkAuthority) error
}

func (rt *Runtime) send(ctx context.Context, exec Executor, r Record, authority *WorkAuthority) (json.RawMessage, error) {
	if guard, ok := rt.Store.(sendGuard); ok {
		if err := guard.CheckSend(ctx, r, authority); err != nil {
			rt.obs().Denied("dispatch_authority")
			return nil, fmt.Errorf("%w: dispatch authority check failed", ErrNotApplied)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotApplied, err)
	}
	if r.Permit != nil && r.Permit.Region != "" {
		fenced, ok := exec.(FencedExecutor)
		if !ok || r.TargetUID == "" || r.TargetVersion == "" || r.Permit.ExpiresAt == nil || !rt.now().Before(*r.Permit.ExpiresAt) {
			return nil, fmt.Errorf("%w: target fencing required", ErrNotApplied)
		}
		return fenced.ExecuteFenced(ctx, r.Plan, r.EffectKey, *r.Permit)
	}
	return exec.Execute(ctx, r.Plan, r.EffectKey)
}
