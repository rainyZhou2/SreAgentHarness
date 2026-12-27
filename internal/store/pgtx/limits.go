package pgtx

import (
	"context"
	"math/rand/v2"
	"strconv"
	"time"
)

const (
	MaxRetries  = 8
	SetTimeouts = `SELECT set_config('lock_timeout', $1, true) WHERE $1 <> '' UNION ALL
		SELECT set_config('statement_timeout', $2, true) WHERE $2 <> ''`
)

func Milliseconds(d time.Duration) string {
	if d <= 0 {
		return ""
	}
	return strconv.FormatInt(max(d.Milliseconds(), 1), 10) + "ms"
}

func Retry(ctx context.Context, retries int, safe func(error) bool, attempt func() error) error {
	for i := 0; ; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := attempt()
		if err == nil || i >= min(retries, MaxRetries) || !safe(err) {
			return err
		}
		delay := time.Duration(min(25<<i, 500)) * time.Millisecond
		timer := time.NewTimer(delay + rand.N(delay))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
