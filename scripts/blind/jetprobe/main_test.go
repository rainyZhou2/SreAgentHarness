package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"testing"
)

func TestQuorumReadinessErrors(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{fmt.Errorf("stream: %w", &jetstream.APIError{Code: 503, ErrorCode: 10008}), true},
		{&jetstream.APIError{Code: 409, ErrorCode: 10158}, true},
		{jetstream.ErrNoStreamResponse, true}, {nats.ErrNoResponders, true},
		{jetstream.ErrStreamNotFound, false}, {context.DeadlineExceeded, false},
		{&jetstream.APIError{Code: 503, ErrorCode: 10039}, false},
		{errors.New("unexpected probe cardinality"), false},
		{nats.ErrAuthorization, false},
	} {
		if got := quorumPending(tc.err); got != tc.want {
			t.Errorf("retry=%t for %v", got, tc.err)
		}
	}
}
