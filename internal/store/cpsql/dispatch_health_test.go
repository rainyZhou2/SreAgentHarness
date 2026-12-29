package cpsql

import (
	"testing"
	"time"
)

func TestControlHealthSeparatesMissingAndEmpty(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		if s.d != Postgres {
			return
		}
		ctx := t.Context()
		h, err := s.ControlHealth(ctx)
		if err != nil || h.CheckpointAge != nil || h.Pending != 0 || h.Oldest != 0 || h.Frozen {
			t.Fatal(h, err)
		}
		s.Clock = func() time.Time { return time.Now().UTC().Add(-time.Minute) }
		mustCreate(t, s, tenant())
		if _, err = s.DB().ExecContext(ctx, "UPDATE dispatch_epochs SET epoch=epoch+1,frozen=true,checkpoint_at=clock_timestamp()-interval '4 minutes'"); err != nil {
			t.Fatal(err)
		}
		h, err = s.ControlHealth(ctx)
		if err != nil || h.CheckpointAge == nil || *h.CheckpointAge < 240 || h.Pending == 0 || h.Oldest < 0 || !h.Frozen {
			t.Fatal(h, err)
		}
	})
}
