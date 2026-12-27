package cpsql

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/work"
)

func TestRolledBackClaimsNeverEscape(t *testing.T) {
	ctx := t.Context()
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "cp.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	tn := tenant()
	mustCreate(t, s, tn)
	mustCreate(t, s, tn)
	if _, err := s.DB().ExecContext(ctx, `
 CREATE TRIGGER fail_second_claim BEFORE UPDATE OF lease_owner ON agent_works
 WHEN EXISTS(SELECT 1 FROM agent_works WHERE lease_owner='first')
 BEGIN SELECT RAISE(ABORT,'claim interrupted'); END;
 CREATE TRIGGER fail_outbox BEFORE UPDATE OF claimed_until ON work_outbox_messages
 WHEN EXISTS(SELECT 1 FROM work_outbox_messages WHERE claimed_until IS NOT NULL)
 BEGIN SELECT RAISE(ABORT,'claim interrupted'); END;`); err != nil {
		t.Fatal(err)
	}
	check := func(n int, err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "claim interrupted") || n != 0 {
			t.Errorf("exposed %d claims on rollback: %v", n, err)
		}
	}
	now := t0.Add(time.Minute)
	works, err := s.ClaimQueue(ctx, "first", work.QueueIncident, now, time.Minute, 2)
	check(len(works), err)
	messages, err := s.ClaimOutbox(ctx, 2, time.Minute)
	check(len(messages), err)
	if _, err := s.DB().ExecContext(ctx, "DROP TRIGGER fail_second_claim; DROP TRIGGER fail_outbox"); err != nil {
		t.Fatal(err)
	}
	works, err = s.ClaimQueue(ctx, "next", work.QueueIncident, now, time.Minute, 2)
	if err != nil || len(works) != 2 {
		t.Fatalf("retry works: %d %v", len(works), err)
	}
	messages, err = s.ClaimOutbox(ctx, 2, time.Minute)
	if err != nil || len(messages) != 2 || messages[0].Attempt != 1 || messages[1].Attempt != 1 {
		t.Fatalf("retry messages: %d %v", len(messages), err)
	}
}
