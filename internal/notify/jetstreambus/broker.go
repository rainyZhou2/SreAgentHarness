package jetstreambus

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"go-sre-harness/internal/jetstreamcfg"
	"go-sre-harness/internal/natsconn"
	"go-sre-harness/internal/notify"
)

type JetStream struct {
	nc       *nats.Conn
	js       jetstream.JetStream
	AckWait  time.Duration
	MaxBatch int
}

func canRetrySetup(err error) bool {
	if errors.Is(err, jetstreamcfg.ErrConfig) || errors.Is(err, nats.ErrAuthorization) || errors.Is(err, jetstream.ErrJetStreamNotEnabledForAccount) {
		return false
	}
	var api *jetstream.APIError
	return !errors.As(err, &api) || api.Code >= 500 || api.Code == 429 || errors.Is(err, jetstream.ErrStreamNotFound)
}

func ConnectJetStream(ctx context.Context, url string, replicas int) (*JetStream, error) {
	if err := jetstreamcfg.Validate(replicas); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	backoff := 200 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		j, err := connectOnce(ctx, url, replicas)
		if err == nil || !canRetrySetup(err) {
			return j, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%w (last error: %v)", ctx.Err(), err)
		case <-time.After(backoff/2 + rand.N(backoff/2)):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func connectOnce(ctx context.Context, url string, replicas int) (*JetStream, error) {
	nc, err := natsconn.Connect(url, "go-sre-harness")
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
	err = jetstreamcfg.Ensure(sctx, js, jetstream.StreamConfig{Replicas: replicas,
		Name: notify.StreamName, Subjects: []string{"harness.run.>"}, Retention: jetstream.WorkQueuePolicy,
		Storage: jetstream.FileStorage, Duplicates: 2 * time.Minute,
	})
	if err != nil {
		nc.Close()
		return nil, err
	}
	err = jetstreamcfg.Ensure(sctx, js, jetstream.StreamConfig{Replicas: replicas,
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
	const duplicateInProgress = 10158
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := j.js.Publish(ctx, subject, payload, jetstream.WithMsgID(msgID))
		var api *jetstream.APIError
		if err == nil || msgID == "" || attempt >= 7 || !errors.As(err, &api) || api.Code != 409 || api.ErrorCode != duplicateInProgress {
			return err
		}
		if attempt == 1 {
			slog.WarnContext(ctx, "JetStream publication still in progress, retrying with original ID")
		}
		delay := min(100*time.Millisecond<<(attempt-1), 2*time.Second)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay/2 + rand.N(delay/2)):
		}
	}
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
	return j.consume(ctx, cons, notify.RunIDOf, h)
}

func (j *JetStream) RunWork(ctx context.Context, h notify.WorkHandler) error {
	cons, err := j.js.CreateOrUpdateConsumer(ctx, notify.WorkStreamName, jetstream.ConsumerConfig{
		Durable: notify.WorkConsumerName, AckPolicy: jetstream.AckExplicitPolicy, AckWait: j.AckWait, MaxAckPending: 10000,
		FilterSubject: notify.WorkSubject,
	})
	if err != nil {
		return err
	}
	return j.consume(ctx, cons, notify.WorkIDOf, notify.Handler(h))
}

func pullNext(ctx context.Context, it jetstream.MessagesContext) (jetstream.Msg, error) {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		msg, err := it.Next(jetstream.NextContext(ctx))
		if !errors.Is(err, jetstream.ErrNoHeartbeat) || attempt >= 6 {
			return msg, err
		}
		slog.WarnContext(ctx, "JetStream heartbeat missed, renewing pull", "attempt", attempt)
	}
}

func (j *JetStream) consume(ctx context.Context, cons jetstream.Consumer, decode func([]byte) (string, error), h notify.Handler) error {
	const maxPullSessions = 10
	var it jetstream.MessagesContext
	defer func() {
		if it != nil {
			it.Stop()
		}
	}()
	var renewals int
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if it == nil {
			next, err := cons.Messages(jetstream.PullMaxMessages(j.MaxBatch), jetstream.PullHeartbeat(5*time.Second))
			if err != nil {
				return err
			}
			it = next
		}
		msg, err := pullNext(ctx, it)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !errors.Is(err, jetstream.ErrNoHeartbeat) || renewals >= maxPullSessions-1 {
				return err
			}
			it.Stop()
			it = nil
			delay := min(time.Second<<renewals, 5*time.Second)
			renewals++
			slog.WarnContext(ctx, "JetStream pull stalled, reopening on the same durable consumer", "attempt", renewals)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay/2 + rand.N(delay/2)):
				continue
			}
		}
		if renewals > 0 {
			slog.InfoContext(ctx, "JetStream delivery resumed", "renewals", renewals)
			renewals = 0
		}
		deliver(ctx, msg, decode, h)
	}
}

func deliver(ctx context.Context, msg jetstream.Msg, decode func([]byte) (string, error), h notify.Handler) {
	id, parseErr := decode(msg.Data())
	if parseErr != nil {
		if err := msg.Term(); err != nil {
			slog.WarnContext(ctx, "JetStream termination failed", "err", err)
		}
		return
	}
	if meta, err := msg.Metadata(); err != nil {
		slog.WarnContext(ctx, "JetStream delivery metadata unavailable", "err", err)
	} else if meta.NumDelivered > 1 {
		slog.InfoContext(ctx, "JetStream redelivery", "stream", meta.Stream, "consumer", meta.Consumer,
			"stream_seq", meta.Sequence.Stream, "deliveries", meta.NumDelivered, "wake_digest", fmt.Sprintf("%x", sha256.Sum256([]byte(id))))
	}
	h(ctx, id, func(ack bool, after time.Duration) {
		var err error
		if ack {
			err = msg.Ack()
		} else {
			err = msg.NakWithDelay(max(after, 100*time.Millisecond))
		}
		if err != nil {
			slog.WarnContext(ctx, "JetStream acknowledgement failed", "ack", ack, "err", err)
		}
	})
}
