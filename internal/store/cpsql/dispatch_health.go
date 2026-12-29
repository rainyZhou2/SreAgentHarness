package cpsql

import (
	"context"
	"errors"
)

type ControlHealth struct {
	Pending       int64
	Oldest        float64
	CheckpointAge *float64
	Frozen        bool
}

func (s *Store) ControlHealth(ctx context.Context) (ControlHealth, error) {
	var h ControlHealth
	if s.d != Postgres {
		return h, errors.New("team database required")
	}
	err := s.db.QueryRowContext(ctx, `SELECT backlog.n,backlog.oldest,extract(epoch FROM statement_timestamp()-checkpoint_at)::float8,
 frozen OR region<>$1 OR (region<>'' AND (build_sha<>$2 OR expires_at<=statement_timestamp()
 OR expires_at>statement_timestamp()+interval '5 minutes' OR checkpoint_at>statement_timestamp()
 OR checkpoint_at<statement_timestamp()-interval '5 minutes'))
 FROM dispatch_epochs CROSS JOIN (
 SELECT count(*) n,greatest(0,extract(epoch FROM statement_timestamp()-min(created_at)))::float8 oldest
 FROM work_outbox_messages WHERE published_at IS NULL) backlog WHERE singleton`, s.DispatchRegion, s.DispatchBuild).Scan(&h.Pending, &h.Oldest, &h.CheckpointAge, &h.Frozen)
	return h, err
}
