package action

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/quota"
)

func refreshResources(ctx context.Context, exec Executor, plan Plan) ([]quota.Quote, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	pf, err := exec.Preflight(ctx, plan)
	if err != nil {
		return nil, err
	}
	if !pf.Allowed {
		return nil, fmt.Errorf("%w: %s", ErrPrecondition, strings.Join(pf.Reasons, "; "))
	}
	if pf.TargetVersion != "" && pf.TargetVersion != plan.TargetVersion {
		return nil, fmt.Errorf("%w: resource target version changed", ErrPrecondition)
	}
	needs, err := quota.Demands(pf.Resources)
	if err != nil || !slices.Equal(needs, plan.Resources) {
		return nil, fmt.Errorf("%w: resource demand changed since approval", ErrPrecondition)
	}
	return pf.Resources, nil
}
