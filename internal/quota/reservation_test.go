package quota

import (
	"context"
	"errors"
	"testing"
	"time"
)

type groupStore struct {
	Store
	cancel     context.CancelFunc
	released   []string
	deadlines  []time.Time
	releaseErr error
}

func (s *groupStore) Reserve(_ context.Context, r LeaseRequest) (Reservation, error) {
	if r.DedupKey == "full" {
		s.cancel()
		return Reservation{}, &ExhaustedError{}
	}
	return Reservation{ID: r.DedupKey, Existing: r.DedupKey == "existing"}, nil
}
func (s *groupStore) Release(ctx context.Context, _ string, id string, _ int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d, _ := ctx.Deadline()
	s.deadlines = append(s.deadlines, d)
	s.released = append(s.released, id)
	return s.releaseErr
}

func TestGroupRollbackSharesDeadlineAndReportsFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := &groupStore{cancel: cancel, releaseErr: errors.New("release unavailable")}
	_, err := Group(ctx, s, LeaseRequest{DedupKey: "first"}, LeaseRequest{DedupKey: "existing"}, LeaseRequest{DedupKey: "second"}, LeaseRequest{DedupKey: "full"})
	if !errors.Is(err, ErrRollback) || !errors.Is(err, s.releaseErr) || !errors.Is(err, ErrExhausted) {
		t.Errorf("lost reserve or rollback error: %v", err)
	}
	if len(s.released) != 2 || s.released[0] != "first" || s.released[1] != "second" {
		t.Fatalf("released=%v", s.released)
	}
	if s.deadlines[0].IsZero() || !s.deadlines[0].Equal(s.deadlines[1]) {
		t.Errorf("not one bounded cleanup: %v", s.deadlines)
	}
}
