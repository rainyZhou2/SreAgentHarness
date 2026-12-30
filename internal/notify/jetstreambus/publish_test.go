package jetstreambus

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type pendingPublisher struct {
	jetstream.JetStream
	calls    int
	failures int
	err      error
}

func (p *pendingPublisher) Publish(_ context.Context, subject string, data []byte, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if subject != "wake" || string(data) != "payload" || len(opts) != 1 {
		return nil, errors.New("changed publication")
	}
	p.calls++
	if p.calls <= p.failures {
		return nil, p.err
	}
	return &jetstream.PubAck{Sequence: 1}, nil
}

func TestPendingDuplicatePublication(t *testing.T) {
	pending := &jetstream.APIError{Code: 409, ErrorCode: 10158}
	for _, tc := range []struct {
		name, key      string
		failure        error
		failures, want int
	}{
		{"pending", "id", pending, 2, 3},
		{"other conflict", "id", &jetstream.APIError{Code: 409, ErrorCode: 10060}, 1, 1},
		{"no id", "", pending, 1, 1},
		{"unknown commit", "id", context.DeadlineExceeded, 1, 1},
		{"exhausted", "id", pending, 100, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := &pendingPublisher{failures: tc.failures, err: tc.failure}
				err := (&JetStream{js: p}).Publish(t.Context(), "wake", tc.key, []byte("payload"))
				if p.calls != tc.want || (tc.want > tc.failures && err != nil) || (tc.want <= tc.failures && !errors.Is(err, tc.failure)) {
					t.Fatalf("calls=%d err=%v", p.calls, err)
				}
			})
		})
	}
	synctest.Test(t, func(t *testing.T) {
		p := &pendingPublisher{failures: 10, err: pending}
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		err := (&JetStream{js: p}).Publish(ctx, "wake", "id", []byte("payload"))
		if !errors.Is(err, context.DeadlineExceeded) || p.calls != 1 {
			t.Fatalf("calls=%d err=%v", p.calls, err)
		}
	})
}
