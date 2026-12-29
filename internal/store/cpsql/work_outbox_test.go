package cpsql

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/work"
)

func TestWorkWakeReplayRespectsCurrentSchedule(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx := t.Context()
		now := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
		s.Clock = func() time.Time { return now }
		n := newWork(tenant(), "lost-publish-reply")
		n.Now = now
		w, _, err := s.CreateWork(ctx, n)
		if err != nil {
			t.Fatal(err)
		}
		take := func() domain.OutboxMessage {
			t.Helper()
			got, err := s.ClaimOutbox(ctx, 1, time.Second)
			if err != nil || len(got) != 1 || workMessageID(t, got[0].Payload) != w.ID {
				t.Fatalf("outbox returned %d messages: %v", len(got), err)
			}
			return got[0]
		}
		first := take()
		future := now.Add(24 * time.Hour)
		if _, err := s.ApplyWork(ctx, work.Mutation{TenantID: w.TenantID, WorkID: w.ID,
			ActorType: "system", ExpectedVersion: w.Version, WakeAt: &future}); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Second)
		retry := take()
		if retry.ID != first.ID || retry.Attempt != first.Attempt+1 {
			t.Fatalf("replay changed outbox identity: %s/%d -> %s/%d", first.ID, first.Attempt, retry.ID, retry.Attempt)
		}
		if claimed, err := s.ClaimDueWorks(ctx, "redelivery", now, time.Minute, 1); err != nil || len(claimed) != 0 {
			t.Fatalf("replayed wake bypassed schedule: %d claims: %v", len(claimed), err)
		}
		if err := s.MarkPublished(ctx, retry.ID); err != nil {
			t.Fatal(err)
		}
		if err := s.MarkPublishFailed(ctx, first.ID, 0); err != nil {
			t.Fatal(err)
		}
		if got, err := s.ClaimOutbox(ctx, 1, time.Second); err != nil || len(got) != 0 {
			t.Fatalf("late failure reopened publication: %d messages: %v", len(got), err)
		}
	})
}

func workMessageID(t *testing.T, payload []byte) string {
	t.Helper()
	var body struct {
		WorkID string `json:"work_id"`
	}
	if err := json.Unmarshal(payload, &body); err != nil {
		t.Fatalf("decode work message: %v", err)
	}
	return body.WorkID
}

func TestWorkOutboxLifecycle(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx := context.Background()
		tn := tenant()
		now := t0
		s.Clock = func() time.Time { return now }
		publishPendingWorkMessages(t, s)
		w, created, err := s.CreateWork(ctx, newWork(tn, "outbox-create"))
		if err != nil || !created {
			t.Fatalf("create work: created=%v err=%v", created, err)
		}
		if _, again, err := s.CreateWork(ctx, newWork(tn, "outbox-create")); err != nil || again {
			t.Fatalf("idempotent create: again=%v err=%v", again, err)
		}
		msgs, err := s.ClaimOutbox(ctx, 10, time.Second)
		if err != nil || len(msgs) != 1 {
			t.Fatalf("claim create: messages=%v err=%v", msgs, err)
		}
		if msgs[0].Subject != "harness.work.wake" || msgs[0].TenantID != tn || workMessageID(t, msgs[0].Payload) != w.ID {
			t.Fatalf("message=%+v payload=%s", msgs[0], msgs[0].Payload)
		}
		concurrent, err := s.ClaimOutbox(ctx, 10, time.Second)
		if err != nil || len(concurrent) != 0 {
			t.Fatalf("leased message was claimed twice: %v %v", concurrent, err)
		}
		if err := s.MarkPublishFailed(ctx, msgs[0].ID, 30*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		beforeRetry, err := s.ClaimOutbox(ctx, 10, time.Second)
		if err != nil || len(beforeRetry) != 0 {
			t.Fatalf("message ignored backoff: %v %v", beforeRetry, err)
		}
		now = now.Add(30 * time.Millisecond)
		retry, err := s.ClaimOutbox(ctx, 10, time.Second)
		if err != nil || len(retry) != 1 || retry[0].ID != msgs[0].ID {
			t.Fatalf("retry=%v err=%v", retry, err)
		}
		if err := s.MarkPublished(ctx, retry[0].ID); err != nil {
			t.Fatal(err)
		}
		published, err := s.ClaimOutbox(ctx, 10, time.Second)
		if err != nil || len(published) != 0 {
			t.Fatalf("published message returned: %v %v", published, err)
		}
		if err := s.WakeWork(ctx, tn, w.ID, "test", "system", "test", nil); err != nil {
			t.Fatal(err)
		}
		wake, err := s.ClaimOutbox(ctx, 10, time.Second)
		if err != nil || len(wake) != 1 || wake[0].ID == msgs[0].ID {
			t.Fatalf("wake message=%v err=%v", wake, err)
		}
	})
}
