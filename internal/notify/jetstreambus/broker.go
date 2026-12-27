package jetstreambus

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go-sre-harness/internal/notify"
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
		Name: notify.StreamName, Subjects: []string{"harness.run.>"}, Retention: jetstream.WorkQueuePolicy,
		Storage: jetstream.FileStorage, Duplicates: 2 * time.Minute,
	})
	if err != nil {
		nc.Close()
		return nil, err
	}
	_, err = js.CreateOrUpdateStream(sctx, jetstream.StreamConfig{
		Name: notify.WorkStreamName, Subjects: []string{"harness.work.>"}, Retention: jetstream.WorkQueuePolicy,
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
func (j *JetStream) Run(ctx context.Context, h notify.Handler) error {
	cons, err := j.js.CreateOrUpdateConsumer(ctx, notify.StreamName, jetstream.ConsumerConfig{
		Durable: notify.ConsumerName, AckPolicy: jetstream.AckExplicitPolicy, AckWait: j.AckWait, MaxAckPending: 10000,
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
		id, perr := notify.RunIDOf(msg.Data())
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

func (j *JetStream) RunWork(ctx context.Context, h notify.WorkHandler) error {
	cons, err := j.js.CreateOrUpdateConsumer(ctx, notify.WorkStreamName, jetstream.ConsumerConfig{
		Durable: notify.WorkConsumerName, AckPolicy: jetstream.AckExplicitPolicy, AckWait: j.AckWait, MaxAckPending: 10000,
		FilterSubject: notify.WorkSubject,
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
		id, parseErr := notify.WorkIDOf(msg.Data())
		if parseErr != nil {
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
