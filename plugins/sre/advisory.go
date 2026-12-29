package sre

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/tools"
)

var (
	advisoryDigest      = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	advisoryID          = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	errAdvisoryEvidence = errors.New("advisory unavailable: incomplete, expired or mismatched evidence")
)

func advisoryClient(conf capability.HTTPConfig) (*capability.Client, error) {
	if conf.TokenFile == "" && conf.TokenEnv == "" && conf.Token == "" || conf.Impersonate != nil {
		return nil, fmt.Errorf("advisory requires a dedicated read-only credential")
	}
	if conf.MaxBytes <= 0 || conf.MaxBytes > 4<<20 {
		conf.MaxBytes = 4 << 20
	}
	return capability.NewPinnedClient(conf)
}

func advisoryArgs(ctx context.Context, tenant string, args json.RawMessage, value any) error {
	call, ok := tools.CallInfoFrom(ctx)
	if !ok || tenant == "" || call.TenantID != tenant || len(args) > 4096 || json.Unmarshal(args, value) != nil {
		return fmt.Errorf("%w: invalid advisory scope", domain.ErrNotDispatched)
	}
	return nil
}

func advisoryGet(ctx context.Context, c *capability.Client, path string, q url.Values, out any) (time.Time, error) {
	start := time.Now().UTC()
	var date time.Time
	err := c.Do(ctx, capability.Request{Method: http.MethodGet, Path: path, Query: q, ResponseDate: &date}, out)
	if err != nil {
		if ctx.Err() != nil {
			return time.Time{}, ctx.Err()
		}
		var status *capability.StatusError
		if errors.As(err, &status) {
			return time.Time{}, fmt.Errorf("advisory read failed: HTTP %d", status.Code)
		}
		return time.Time{}, errAdvisoryEvidence
	}
	if date.Before(start.Add(-5*time.Second)) || date.After(time.Now().UTC().Add(5*time.Second)) {
		return time.Time{}, errAdvisoryEvidence
	}
	return date, nil
}
