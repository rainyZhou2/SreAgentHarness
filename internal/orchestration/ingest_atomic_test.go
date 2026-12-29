package orchestration

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
)

func TestDecisionFailureRollsBackEventEffects(t *testing.T) {
	h := newHarness(t, domain.RiskR1, alertRule())
	if _, err := h.store.DB().ExecContext(h.ctx, `CREATE TRIGGER reject_decision BEFORE INSERT ON event_correlation_decisions BEGIN SELECT RAISE(ABORT,'injected'); END`); err != nil {
		t.Fatal(err)
	}
	rec := h.event("alert.firing", "service://prod/search", h.clock.Now(), nil)
	if rec.State != eventing.StateFailed || rec.WorkID != "" || rec.Attempts != 1 {
		t.Fatalf("failed decision was acknowledged as success: %+v", rec)
	}
	before, err := h.store.AlertProjection(h.ctx, "t1", rec.InboxID)
	if err != nil || before.Instance.ID == "" {
		t.Fatalf("missing source receipt: %+v %v", before, err)
	}
	for _, table := range []string{"event_correlation_decisions", "agent_works", "work_events", "work_outbox_messages", "work_correlations"} {
		var n int
		if err := h.store.DB().QueryRowContext(h.ctx, "SELECT count(*) FROM "+table).Scan(&n); err != nil || n != 0 {
			t.Fatalf("%s leaked %d rows: %v", table, n, err)
		}
	}
	if _, err := h.store.DB().ExecContext(h.ctx, "DROP TRIGGER reject_decision"); err != nil {
		t.Fatal(err)
	}
	if n, err := h.ing.Sweep(h.ctx, 0, 64); n != 0 || err != nil {
		t.Fatalf("retry too early n=%d err=%v", n, err)
	}
	h.clock.Add(time.Minute)
	if n, err := h.ing.Sweep(h.ctx, 0, 64); n != 1 || err != nil {
		t.Fatalf("recovery n=%d err=%v", n, err)
	}
	got, err := h.store.GetEvent(h.ctx, "t1", rec.InboxID)
	if err != nil || got.State != eventing.StateProcessed || got.WorkID == "" || got.Attempts != 2 {
		t.Fatalf("replay=%+v err=%v", got, err)
	}
	if err := h.ing.Process(h.ctx, got); err != nil {
		t.Fatal(err)
	}
	d, ok, err := h.store.GetDecision(h.ctx, "t1", rec.InboxID)
	if err != nil || !ok || d.WorkID != got.WorkID || d.Decision != "created" {
		t.Fatalf("decision=%+v err=%v", d, err)
	}
	if d.Alert == nil || d.Alert.InstanceID != before.Instance.ID {
		t.Fatalf("source fact changed during retry: %+v", d)
	}
	if _, err := h.store.GetWork(h.ctx, "t1", d.WorkID); err != nil {
		t.Fatal(err)
	}
}

func TestEventOffloadNeedsReadableContent(t *testing.T) {
	h := newHarness(t, domain.RiskR1, alertRule())
	h.ing.Inbox = eventing.InboxPolicy{Async: true, OffloadBytes: 8}
	h.ing.Artifacts = artifact.NewMemory()
	env := recoveryEvent("large")
	env.TenantID, env.Source = "t1", "am"
	env.Payload = []byte(`{"large":12345}`)
	rec, created, err := h.ing.Accept(h.ctx, env, true)
	if err != nil || !created || len(rec.Envelope.Payload) > 0 || rec.Envelope.PayloadRef == "" {
		t.Fatalf("stored=%+v err=%v", rec, err)
	}
	if got, created, err := h.ing.Accept(h.ctx, env, true); err != nil || created || got.InboxID != rec.InboxID {
		t.Fatalf("retry=%+v err=%v", got, err)
	}
	h.ing.Artifacts = artifact.NewMemory()
	if n, err := h.ing.Sweep(h.ctx, 0, 64); n != 0 || err == nil {
		t.Fatalf("missing artifact processed n=%d err=%v", n, err)
	}
	if _, ok, err := h.store.GetDecision(h.ctx, "t1", rec.InboxID); err != nil || ok {
		t.Fatal("decision completed without verified payload")
	}
}

func TestSourceManifestGapAndConflictBlockCheckpoint(t *testing.T) {
	h := newHarness(t, domain.RiskR1, alertRule())
	h.ing.Inbox.Async = true
	page := eventing.SourceReconcilePage{Events: []eventing.Envelope{recoveryEvent("one")}, EventIDs: []string{"one", "two"}, NextCursor: "p1"}
	r := newSourceRecovery(h, map[string]eventing.SourceReconciler{"alerts": sourceReconcilerFunc(func(context.Context, eventing.SourceReconcileRequest) (eventing.SourceReconcilePage, error) {
		return page, nil
	})})
	if err := r.Tick(h.ctx); !errors.Is(err, eventing.ErrInvalidReconcilePage) {
		t.Fatalf("gap accepted: %v", err)
	}
	h.clock.Add(r.Retry)
	page.Events = append(page.Events, recoveryEvent("two"))
	if err := r.Tick(h.ctx); err != nil {
		t.Fatal(err)
	}
	rec, err := h.store.GetEventByKey(h.ctx, "t1", "alerts", "one")
	if err != nil || rec.State != eventing.StateNew {
		t.Fatalf("async recovery=%+v err=%v", rec, err)
	}
	page.NextCursor = "p2"
	page.Events[0].Labels = map[string]string{"severity": "critical"}
	if err := r.Tick(h.ctx); !errors.Is(err, eventing.ErrConflict) {
		t.Fatalf("conflict accepted: %v", err)
	}
	cp, ok, err := h.store.SourceCheckpoint(h.ctx, "t1", "alerts")
	if err != nil || !ok || cp.Cursor != "p1" || cp.NextRetryAt == nil {
		t.Fatalf("checkpoint=%+v err=%v", cp, err)
	}
}

func TestInboxStormCannotHideEscalationOrRecovery(t *testing.T) {
	h := newHarness(t, domain.RiskR1, symptomAlertRule(eventing.ActionCreate))
	tpl := mitigateTemplate()
	tpl.Limits.MaxEventRate = 1
	catalog, err := NewCatalog([]work.Template{tpl})
	if err != nil {
		t.Fatal(err)
	}
	h.ing.Catalog = catalog
	fire := func(kind, severity string) eventing.Record {
		h.clock.Add(time.Second)
		return ingestAlert(t, h, "latency", kind, "service://prod/search", "errors", map[string]string{"severity": severity})
	}
	first := fire("alert.firing", "warning")
	var last eventing.Record
	for range 8 {
		last = fire("alert.firing", "warning")
	}
	d, ok, err := h.store.GetDecision(h.ctx, "t1", last.InboxID)
	if err != nil || !ok || last.Decision != "attached_throttled" || d.Storm == nil || d.Storm.Count != 9 || len(d.Storm.Samples) != 4 || d.Storm.Samples[0] != first.InboxID {
		t.Fatalf("storm=%+v err=%v", d, err)
	}
	escalated := fire("alert.firing", "critical")
	if escalated.Decision != "attached" || escalated.WorkID != first.WorkID {
		t.Fatalf("escalation=%+v", escalated)
	}
	d, _, _ = h.store.GetDecision(h.ctx, "t1", escalated.InboxID)
	if d.Storm == nil || d.Storm.Severity != "critical" || d.Storm.Count != 1 || len(d.Wakes) != 1 {
		t.Fatalf("escalation decision=%+v", d)
	}
	resolved := fire("alert.resolved", "critical")
	if resolved.Decision != "attached" || resolved.WorkID != first.WorkID {
		t.Fatalf("resolution=%+v", resolved)
	}
	reopened := fire("alert.firing", "warning")
	d, _, _ = h.store.GetDecision(h.ctx, "t1", reopened.InboxID)
	if d.Storm == nil || d.Storm.Count != 1 || reopened.Decision != "attached" {
		t.Fatalf("reopened decision=%+v", d)
	}
}

func TestInboxWorkerDrainAndShutdown(t *testing.T) {
	h := newHarness(t, domain.RiskR1, alertRule())
	h.ing.Inbox = eventing.InboxPolicy{Async: true, Workers: 2}
	for i := range 80 {
		e := recoveryEvent(fmt.Sprint(i))
		e.TenantID, e.Source = "t1", "am"
		if _, fresh, err := h.ing.Accept(h.ctx, e, true); !fresh || err != nil {
			t.Fatalf("admission=%d %v", i, err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.ing.RunInbox(ctx) }()
	for ctx.Err() == nil {
		audit, err := h.store.AuditInbox(ctx, "", 100)
		if err != nil {
			t.Fatal(err)
		}
		if audit.Completed == 80 {
			if audit.Scanned != 80 || audit.Pending+audit.Dead+audit.MissingDecision+audit.MissingWake+audit.MissingWork > 0 {
				t.Fatalf("audit=%+v", audit)
			}
			break
		}
		runtime.Gosched()
	}
	if ctx.Err() != nil {
		t.Fatal(ctx.Err())
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestInboxBatchStopsExternalReadsAtLeaseDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, domain.RiskR1)
		h.ing.Inbox.Async = true
		for i := range 3 {
			e := recoveryEvent(fmt.Sprint(i))
			e.TenantID, e.Source = "t1", "am"
			if _, fresh, err := h.ing.Accept(h.ctx, e, true); !fresh || err != nil {
				t.Fatal(fresh, err)
			}
		}
		started := time.Now()
		calls := 0
		h.ing.Neighbors = func(ctx context.Context, _, _ string) ([]string, error) {
			calls++
			start := time.Now()
			<-ctx.Done()
			h.clock.Add(time.Since(start))
			return nil, ctx.Err()
		}
		if n, err := h.ing.Sweep(h.ctx, 0, 64); n != 0 || !errors.Is(err, context.DeadlineExceeded) || calls != 2 || time.Since(started) > cpsql.InboxLease {
			t.Fatalf("completed=%d lookups=%d elapsed=%v err=%v", n, calls, time.Since(started), err)
		}
		h.ing.Neighbors = nil
		if n, err := h.ing.Sweep(h.ctx, 0, 64); n != 3 || err != nil {
			t.Fatalf("reclaimed=%d err=%v", n, err)
		}
	})
}
