package cpsql

import (
	"database/sql"
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/work"
)

func TestDispatchFreezePreservesReconciliation(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		if s.d != Postgres {
			return
		}
		ctx := t.Context()
		w := mustCreate(t, s, tenant())
		w, err := s.ApplyWork(ctx, work.Mutation{ActorType: "system", ActorID: "test", TenantID: w.TenantID, WorkID: w.ID, ExpectedVersion: w.Version, Status: st(work.StatusActive), Now: t0})
		if err != nil {
			t.Fatal(err)
		}
		r := readyAction(t, s, w)
		if _, err = s.DB().ExecContext(ctx, "UPDATE dispatch_epochs SET epoch=epoch+1,frozen=true"); err != nil {
			t.Fatal(err)
		}
		if _, err = dispatchAction(s, r); !errors.Is(err, action.ErrPrecondition) {
			t.Fatalf("frozen dispatch: %v", err)
		}
		if _, err = s.DB().ExecContext(ctx, "UPDATE dispatch_epochs SET frozen=false"); err == nil {
			t.Fatal("accepted stale thaw")
		}
		if _, err = s.DB().ExecContext(ctx, "UPDATE dispatch_epochs SET epoch=epoch+1,frozen=false"); err != nil {
			t.Fatal(err)
		}
		sent, err := dispatchAction(s, r)
		if err != nil || sent.Permit == nil || sent.EffectKey != r.EffectKey {
			t.Fatal(err)
		}
		if err = s.CheckSend(ctx, sent, nil); err != nil {
			t.Fatal(err)
		}
		if _, err = s.DB().ExecContext(ctx, "UPDATE dispatch_epochs SET epoch=epoch+1,frozen=true"); err != nil {
			t.Fatal(err)
		}
		if err = s.CheckSend(ctx, sent, nil); !errors.Is(err, action.ErrPrecondition) {
			t.Fatalf("late send: %v", err)
		}
		sent.State = action.StateEffectUnknown
		sent.UpdatedAt = t0.Add(time.Minute)
		got, err := s.UpdateAction(ctx, sent, sent.Version)
		if err != nil || got.State != action.StateEffectUnknown || got.EffectKey != r.EffectKey {
			t.Fatal(err)
		}
	})
}

func TestRegionalPermitBindsReleaseTargetAndClock(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		if s.d != Postgres {
			return
		}
		ctx := t.Context()
		r := action.Record{Plan: action.Plan{TargetUID: "uid", TargetVersion: "v10"}}
		s.DispatchRegion, s.DispatchBuild = "east", "candidate"
		check := func(want bool) {
			t.Helper()
			err := s.tx(ctx, func(tx *sql.Tx) error { _, err := s.dispatchPermit(ctx, tx, r); return err })
			if (err == nil) != want || err != nil && !errors.Is(err, action.ErrPrecondition) {
				t.Fatalf("want=%v got=%v", want, err)
			}
		}
		check(false)
		_, err := s.DB().ExecContext(ctx, `UPDATE dispatch_epochs SET epoch=2,region='east',expires_at=clock_timestamp()+interval '60 seconds',
   checkpoint_at=clock_timestamp(),target_uids=ARRAY['uid'],build_sha='candidate',evidence_digest='sha256:'||repeat('0',64)`)
		if err != nil {
			t.Fatal(err)
		}
		check(true)
		s.DispatchBuild = "old"
		check(false)
		s.DispatchBuild, s.DispatchRegion = "candidate", "west"
		check(false)
		s.DispatchRegion = "east"
		r.TargetUID = "unapproved"
		check(false)
		r.TargetUID = "uid"
		if _, err = s.DB().ExecContext(ctx, "UPDATE dispatch_epochs SET epoch=3,checkpoint_at=clock_timestamp()-interval '301 seconds'"); err != nil {
			t.Fatal(err)
		}
		check(false)
	})
}
