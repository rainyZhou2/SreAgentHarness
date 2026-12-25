// Package notify carries run wake-ups. Delivery is at-least-once and may be
// lost or duplicated; correctness never depends on it (ADR-002).
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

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

func runIDOf(payload []byte) (string, error) {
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
			id, err := runIDOf(p)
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

// ---------- NATS JetStream ----------

const (
	StreamName   = "HARNESS_RUNS"
	ConsumerName = "harness-workers"
)

type JetStream struct {
	nc       *nats.Conn
	js       jetstream.JetStream
	AckWait  time.Duration
	MaxBatch int
}

// ConnectJetStream connects and ensures the stream exists. The broker may come
// up after the harness (or be restarting), so setup is retried with backoff
// until ctx ends; the database stays the source of truth meanwhile.
func ConnectJetStream(ctx context.Context, url string) (*JetStream, error) {
	backoff := 200 * time.Millisecond
	for {
		j, err := connectOnce(ctx, url)
		if err == nil {
			return j, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%w (last error: %v)", ctx.Err(), err)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func connectOnce(ctx context.Context, url string) (*JetStream, error) {
	nc, err := nats.Connect(url, nats.Name("go-sre-harness"), nats.MaxReconnects(-1))
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, err
	}
	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err = js.CreateOrUpdateStream(sctx, jetstream.StreamConfig{
		Name: StreamName, Subjects: []string{"harness.run.>"}, Retention: jetstream.WorkQueuePolicy,
		Storage: jetstream.FileStorage, Duplicates: 2 * time.Minute,
	})
	if err != nil {
		nc.Close()
		return nil, err
	}
	_, err = js.CreateOrUpdateStream(sctx, jetstream.StreamConfig{
		Name: WorkStreamName, Subjects: []string{"harness.work.>"}, Retention: jetstream.WorkQueuePolicy,
		Storage: jetstream.FileStorage, Duplicates: 2 * time.Minute,
	})
	if err != nil {
		nc.Close()
		return nil, err
	}
	return &JetStream{nc: nc, js: js, AckWait: 10 * time.Minute, MaxBatch: 64}, nil
}

func (j *JetStream) Close() { j.nc.Close() }

func (j *JetStream) Publish(ctx context.Context, subject, msgID string, payload []byte) error {
	_, err := j.js.Publish(ctx, subject, payload, jetstream.WithMsgID(msgID))
	return err
}

// Run pulls with a durable consumer and hands each message to h, which
// bounds concurrency by blocking while all worker slots are busy. AckWait must exceed a step's
// worst-case duration; a late ack only causes a harmless duplicate wake-up.
func (j *JetStream) Run(ctx context.Context, h Handler) error {
	cons, err := j.js.CreateOrUpdateConsumer(ctx, StreamName, jetstream.ConsumerConfig{
		Durable: ConsumerName, AckPolicy: jetstream.AckExplicitPolicy, AckWait: j.AckWait, MaxAckPending: 10000,
	})
	if err != nil {
		return err
	}
	it, err := cons.Messages(jetstream.PullMaxMessages(j.MaxBatch))
	if err != nil {
		return err
	}
	go func() { <-ctx.Done(); it.Stop() }()
	for {
		msg, err := it.Next()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				return ctx.Err()
			}
			return err
		}
		id, perr := runIDOf(msg.Data())
		if perr != nil {
			_ = msg.Term()
			continue
		}
		h(ctx, id, func(ack bool, after time.Duration) {
			if ack {
				_ = msg.Ack()
			} else {
				_ = msg.NakWithDelay(max(after, 100*time.Millisecond))
			}
		})
	}
}
