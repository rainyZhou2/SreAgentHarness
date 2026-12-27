// Package notify carries run wake-ups. Delivery is at-least-once and may be
// lost or duplicated; correctness never depends on it (ADR-002).
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"

	"go-sre-harness/internal/obs"
)

// Handler receives a wake-up. It may block to apply backpressure (e.g. until
// a worker slot is free), may finish asynchronously, and must call done once.
type Handler func(ctx context.Context, runID string, done func(ack bool, redeliverAfter time.Duration))

// Publisher publishes outbox messages; msgID enables broker de-duplication.
type Publisher interface {
	Publish(ctx context.Context, subject, msgID string, payload []byte) error
}

// Subscriber delivers wake-ups to handler, bounded by the caller's pool.
type Subscriber interface {
	Run(ctx context.Context, h Handler) error
}

func RunIDOf(payload []byte) (string, error) {
	var p struct {
		RunID string `json:"run_id"`
	}
	if err := json.Unmarshal(payload, &p); err != nil || p.RunID == "" {
		return "", fmt.Errorf("notify: bad payload")
	}
	return p.RunID, nil
}

// ---------- in-process (single binary / tests) ----------

const defaultMaxPendingRedeliveries = 1024

// Local is an in-memory broker. Messages that do not fit are dropped: the
// reconciler re-wakes idle runs, so loss only adds latency.
type Local struct {
	ch              chan []byte
	workCh          chan []byte
	redeliverSem    chan struct{}
	drops           atomic.Int64
	redeliveryDrops atomic.Int64
	dropMetric      *obs.Counter
}

func NewLocal(buffer int) *Local {
	semCap := max(buffer, defaultMaxPendingRedeliveries)
	return &Local{
		ch:           make(chan []byte, buffer),
		workCh:       make(chan []byte, buffer),
		redeliverSem: make(chan struct{}, semCap),
	}
}

// RegisterMetrics attaches the local broker to the process registry before use.
func (l *Local) RegisterMetrics(reg *obs.Registry) {
	c := reg.Counter("harness_local_wakeup_drops_total", "Local wake-ups dropped while waiting for reconciliation.", "reason")
	l.dropMetric = &c
}

// Drops reports how many wake-up messages were dropped because the in-memory
// buffer was full.
func (l *Local) Drops() int64 { return l.drops.Load() }

// RedeliveryDrops reports how many delayed nack redeliveries were dropped
// because the bounded redelivery pool was saturated.
func (l *Local) RedeliveryDrops() int64 { return l.redeliveryDrops.Load() }

func (l *Local) scheduleRedeliver(ctx context.Context, subject string, payload []byte, after time.Duration) {
	if ctx.Err() != nil {
		return
	}
	select {
	case l.redeliverSem <- struct{}{}:
	default:
		l.redeliveryDrops.Add(1)
		if l.dropMetric != nil {
			l.dropMetric.Inc("redelivery_full")
		}
		return
	}
	go func() {
		defer func() { <-l.redeliverSem }()
		t := time.NewTimer(max(after, 100*time.Millisecond))
		defer t.Stop()
		select {
		case <-t.C:
			if ctx.Err() == nil {
				l.enqueue(subject, payload)
			}
		case <-ctx.Done():
		}
	}()
}

func (l *Local) Publish(ctx context.Context, subject, _ string, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.enqueue(subject, bytes.Clone(payload))
	return nil
}

func (l *Local) enqueue(subject string, payload []byte) {
	ch := l.ch
	if subject == WorkSubject {
		ch = l.workCh
	}
	select {
	case ch <- payload:
	default:
		l.drops.Add(1)
		if l.dropMetric != nil {
			l.dropMetric.Inc("buffer_full")
		}
	}
}

func (l *Local) Run(ctx context.Context, h Handler) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case p := <-l.ch:
			id, err := RunIDOf(p)
			if err != nil {
				continue
			}
			h(ctx, id, func(ack bool, after time.Duration) {
				if ack {
					return
				}
				l.scheduleRedeliver(ctx, "", p, after)
			})
		}
	}
}

const (
	StreamName   = "HARNESS_RUNS"
	ConsumerName = "harness-workers"
)
