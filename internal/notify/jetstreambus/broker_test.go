package jetstreambus

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type testPull struct {
	jetstream.MessagesContext
	errs  []error
	calls int
}

type outageConsumer struct {
	jetstream.Consumer
	opened, stopped int
	failures        int
}

type outagePull struct {
	testPull
	owner *outageConsumer
}

func (p *outagePull) Stop() { p.owner.stopped++ }

func (c *outageConsumer) Messages(...jetstream.PullMessagesOpt) (jetstream.MessagesContext, error) {
	if c.opened != c.stopped {
		return nil, errors.New("overlapping iterators")
	}
	c.opened++
	p := &outagePull{owner: c}
	if c.opened > c.failures {
		p.errs = []error{jetstream.ErrConsumerDeleted}
	}
	return p, nil
}

func TestConsumerSurvivesQuorumLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		c := &outageConsumer{failures: 5}
		err := (&JetStream{MaxBatch: 64}).consume(t.Context(), c, nil, nil)
		if !errors.Is(err, jetstream.ErrConsumerDeleted) || c.opened != 6 || c.stopped != 6 || time.Since(start) < time.Second {
			t.Fatalf("result %v, opened %d, stopped %d in %v", err, c.opened, c.stopped, time.Since(start))
		}
	})
}

func TestConsumerRenewalBoundAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := &JetStream{MaxBatch: 64}
		c := &outageConsumer{failures: 100}
		if err := j.consume(t.Context(), c, nil, nil); !errors.Is(err, jetstream.ErrNoHeartbeat) || c.opened != 10 || c.stopped != 10 {
			t.Fatalf("exhaustion %v / %d / %d", err, c.opened, c.stopped)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c = &outageConsumer{failures: 100}
		done := make(chan error, 1)
		go func() { done <- j.consume(ctx, c, nil, nil) }()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || c.opened != 1 || c.stopped != 1 {
			t.Fatalf("cancellation %v / %d / %d", err, c.opened, c.stopped)
		}
	})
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
