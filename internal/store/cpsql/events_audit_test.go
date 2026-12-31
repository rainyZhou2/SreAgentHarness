package cpsql

import (
	"context"
	"testing"
	"time"
)

func TestInboxAuditHandoff(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		tn, now := tenant(), time.Now().UTC()
		add := func(id string) string {
			t.Helper()
			r, _, err := s.InsertEvent(ctx, inboxInput(t, tn, id, now), now)
			if err != nil {
				t.Fatal(err)
			}
			return r.InboxID
		}
		first, second := add("one"), add("two")
		scan := func(after string, size int, want bool) InboxAudit {
			t.Helper()
			a, ok, err := s.ScheduledInboxAudit(ctx, after, size, time.Minute, time.Hour)
			if err != nil || ok != want {
				t.Fatalf("audit=%+v claimed=%v want=%v err=%v", a, ok, want, err)
			}
			return a
		}
		a := scan("", 1, true)
		if a.Pending != 1 || a.Next != first || a.After != "" {
			t.Fatal(a)
		}
		if s.d == SQLite {
			if a := scan(first, 2, true); a.Pending != 1 || a.After != first || a.Next != "" {
				t.Fatal(a)
			}
			return
		}
		scan("", 1, false)
		add("during")
		exec := func(query string) {
			t.Helper()
			if _, err := s.db.ExecContext(ctx, query); err != nil {
				t.Fatal(err)
			}
		}
		const ready = "UPDATE event_inbox_audit SET due_at=clock_timestamp()"
		exec(ready)
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, "SELECT singleton FROM event_inbox_audit FOR UPDATE"); err != nil {
			t.Fatal(err)
		}
		scan("", 2, false)
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		exec(`CREATE FUNCTION block_progress() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END; $$`)
		exec(`CREATE TRIGGER refuse_progress BEFORE UPDATE ON event_inbox_audit FOR EACH ROW EXECUTE FUNCTION block_progress()`)
		if _, ok, err := s.ScheduledInboxAudit(ctx, "", 2, time.Minute, time.Hour); err == nil || ok {
			t.Fatalf("lost progress: claimed=%v err=%v", ok, err)
		}
		exec("DROP TRIGGER refuse_progress ON event_inbox_audit")
		if a := scan(second, 2, true); a.Pending != 1 || a.After != first || a.Next != "" {
			t.Fatalf("new replica did not finish the original range: %+v", a)
		}
		scan("", 4, false)
		exec(ready)
		if a := scan(first, 4, true); a.Pending != 3 || a.After != "" || a.Next != "" {
			t.Fatalf("next cycle: %+v", a)
		}
		exec("TRUNCATE event_inbox_audit")
		if _, ok, err := s.ScheduledInboxAudit(ctx, "", 2, time.Minute, time.Hour); err == nil || ok {
			t.Fatalf("missing cursor: claimed=%v err=%v", ok, err)
		}
	})
}
