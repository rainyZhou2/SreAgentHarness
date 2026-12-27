package notify

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

const (
	WorkSubject      = "harness.work.wake"
	WorkStreamName   = "HARNESS_WORKS"
	WorkConsumerName = "harness-work-orchestrators"
)

type WorkHandler func(ctx context.Context, workID string, done func(ack bool, redeliverAfter time.Duration))

type WorkSubscriber interface {
	RunWork(ctx context.Context, h WorkHandler) error
}

func WorkIDOf(payload []byte) (string, error) {
	var p struct {
		WorkID string `json:"work_id"`
	}
	if err := json.Unmarshal(payload, &p); err != nil || p.WorkID == "" {
		return "", fmt.Errorf("notify: bad work payload")
	}
	return p.WorkID, nil
}

func (l *Local) RunWork(ctx context.Context, h WorkHandler) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case p := <-l.workCh:
			id, err := WorkIDOf(p)
			if err != nil {
				continue
			}
			h(ctx, id, func(ack bool, after time.Duration) {
				if ack {
					return
				}
				l.scheduleRedeliver(ctx, WorkSubject, p, after)
			})
		}
	}
}
