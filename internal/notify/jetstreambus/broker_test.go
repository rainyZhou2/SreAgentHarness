package jetstreambus

import (
	"context"
	"errors"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

type testPull struct {
	jetstream.MessagesContext
	errs  []error
	calls int
}

func (p *testPull) Next(...jetstream.NextOpt) (jetstream.Msg, error) {
	p.calls++
	if len(p.errs) == 0 {
		return nil, jetstream.ErrNoHeartbeat
	}
	err := p.errs[0]
	p.errs = p.errs[1:]
	return nil, err
}

func TestPullRecovery(t *testing.T) {
	for _, tc := range []struct {
		name     string
		errs     []error
		expected error
		calls    int
	}{
		{"leader change", []error{jetstream.ErrNoHeartbeat, nil}, nil, 2},
		{"closed while active", []error{jetstream.ErrMsgIteratorClosed}, jetstream.ErrMsgIteratorClosed, 1},
		{"deleted", []error{jetstream.ErrConsumerDeleted}, jetstream.ErrConsumerDeleted, 1},
		{"persistent outage", nil, jetstream.ErrNoHeartbeat, 6},
		{"shutdown", nil, context.Canceled, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.expected == context.Canceled {
				cancel()
			}
			p := &testPull{errs: tc.errs}
			_, err := pullNext(ctx, p)
			if !errors.Is(err, tc.expected) || p.calls != tc.calls {
				t.Fatalf("err=%v calls=%d", err, p.calls)
			}
		})
	}
}

func TestBrokerRejectsSetupAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := ConnectJetStream(ctx, "://invalid", 3)
	if err != context.Canceled {
		t.Fatalf("unexpected connection attempt: %v", err)
	}
}

func TestBrokerRejectsPermanentSetupFailures(t *testing.T) {
	for _, tc := range []struct {
		err   error
		retry bool
	}{
		{&jetstream.APIError{Code: 400, ErrorCode: 10005}, false},
		{jetstream.ErrStreamNotFound, true},
		{&jetstream.APIError{Code: 503}, true},
		{jetstream.ErrStreamNameAlreadyInUse, false},
		{jetstream.ErrJetStreamNotEnabledForAccount, false},
		{jetstream.ErrNoStreamResponse, true},
	} {
		if canRetrySetup(tc.err) != tc.retry {
			t.Errorf("wrong retry for %v", tc.err)
		}
	}
}
