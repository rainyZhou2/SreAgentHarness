package cpsql

import (
	"testing"
	"time"

	"go-sre-harness/internal/eventing"
)

func TestInboxBacklogSeparatesDeadLettersAndPending(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		batch := batchInputs(t, tn, "new", "retry", "dead", "dead-again", "ignored")
		for i, e := range batch {
			at := t0.Add(time.Duration(i) * time.Second)
			rec, created, err := s.InsertEvent(ctx, e.Envelope, at)
			if err != nil || !created {
				t.Fatalf("insert %d: %v", i, err)
			}
			switch i {
			case 1, 2, 3:
				attempts := 1
				if i == 1 {
					attempts = 2
				}
				err = s.MarkEvent(ctx, tn, rec.InboxID, eventing.StateFailed, "", "", "invalid", attempts)
			case 4:
				err = s.MarkEvent(ctx, tn, rec.InboxID, eventing.StateIgnored, "", "no_rule", "", 1)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		b, err := s.Backlog(ctx, t0.Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if len(b.Inbox) != 3 || b.Inbox[eventing.StateNew] != (BacklogItem{1, time.Minute}) ||
			b.Inbox[eventing.StateFailed] != (BacklogItem{1, 59 * time.Second}) ||
			b.Inbox[eventing.StateDead] != (BacklogItem{2, 58 * time.Second}) {
			t.Fatalf("inbox backlog %+v", b.Inbox)
		}
	})
}
