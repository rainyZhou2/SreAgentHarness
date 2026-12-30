package orchestration

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/continuous"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
)

func signalHarness(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t, domain.RiskR1,
		eventing.Rule{Name: "start", Group: "health", Match: eventing.Predicate{EventTypes: []string{"signal.start"}}, Key: eventing.KeySubject, Template: "mitigate"},
		eventing.Rule{Name: "follow", Group: "health", Match: eventing.Predicate{EventTypes: []string{"signal.follow"}}, Key: eventing.KeySubject, Action: eventing.ActionAttach})
	h.ing.Inbox.Async = true
	return h
}

func admitSignals(t *testing.T, h *harness, kinds ...string) []eventing.Admission {
	t.Helper()
	batch := make([]eventing.Envelope, len(kinds))
	for i, kind := range kinds {
		batch[i] = eventing.Envelope{TenantID: "t1", Source: "probe", ID: cpkit.NewID(), Type: "signal." + kind, SubjectRef: "deployment://prod/checkout"}
	}
	items, err := h.ing.AcceptBatch(h.ctx, batch)
	if err != nil || len(items) != len(batch) {
		t.Fatal(len(items), err)
	}
	return items
}

func TestWorkBatchContiguousRoutesAndGeneration(t *testing.T) {
	h := signalHarness(t)
	reg := obs.NewRegistry()
	h.ing.Metrics = NewMetrics(reg, nil)
	reads := 0
	h.ing.Neighbors = func(context.Context, string, string) ([]string, error) { reads++; return nil, nil }
	process := func(kinds ...string) []eventing.Decision {
		t.Helper()
		items := admitSignals(t, h, kinds...)
		if n, err := h.ing.Sweep(h.ctx, 0, 64); n != len(items) || err != nil {
			t.Fatal(n, err)
		}
		result := make([]eventing.Decision, len(items))
		for i, item := range items {
			d, ok, err := h.store.GetDecision(h.ctx, "t1", item.Record.InboxID)
			if err != nil || !ok {
				t.Fatal(i, ok, err)
			}
			r, err := h.store.GetEvent(h.ctx, "t1", d.InboxID)
			if err != nil || r.Attempts != 1 || r.LeaseOwner != "" || r.WorkID != d.WorkID || r.Decision != d.Decision || (r.State == eventing.StateProcessed) != (d.WorkID != "") {
				t.Fatal(r, d, err)
			}
			result[i] = d
		}
		return result
	}
	got := process("follow", "follow", "start", "start", "unmatched", "start", "start", "follow", "follow")
	for i, want := range []string{cpsql.CorrNoWork, cpsql.CorrNoWork, cpsql.CorrCreated, cpsql.CorrAttached, "no_rule", cpsql.CorrAttached, cpsql.CorrAttached, cpsql.CorrAttached, cpsql.CorrAttached} {
		d := got[i]
		if d.Decision != want || i < 2 && (d.Reason != eventing.NoOpenWorkReason || d.Basis != "none") || i >= 2 && i != 4 && (len(d.Wakes) != 1 || d.WorkID != got[2].WorkID) {
			t.Fatalf("index=%d want=%s decision=%+v", i, want, d)
		}
	}
	var metrics strings.Builder
	reg.Write(h.ctx, &metrics)
	if reads != 3 || !strings.Contains(metrics.String(), `harness_event_correlation_batch_size_count{route="work"} 4`) ||
		!strings.Contains(metrics.String(), `harness_event_correlation_batch_size_sum{route="work"} 8`) {
		t.Fatalf("reads=%d metrics=%s", reads, metrics.String())
	}
	if _, err := h.command(got[2].WorkID, work.CmdCancel, nil); err != nil {
		t.Fatal(err)
	}
	if afterClose := process("follow", "follow"); afterClose[0].Decision != cpsql.CorrNoWork || afterClose[1].Decision != cpsql.CorrNoWork {
		t.Fatal(afterClose)
	}
	reopened := process("start", "start")
	h.clock.Add(eventing.DefaultWindow)
	afterExpiry := process("start", "start")
	if reopened[0].WorkID == got[2].WorkID || afterExpiry[0].WorkID == reopened[0].WorkID || afterExpiry[0].Decision != cpsql.CorrCreated || afterExpiry[1].WorkID != afterExpiry[0].WorkID {
		t.Fatal(reopened, afterExpiry)
	}
}

func TestWorkBatchFallsBackOnWatchAndFailedDecision(t *testing.T) {
	t.Run("watch", func(t *testing.T) {
		h := signalHarness(t)
		tpl := work.Template{ID: "monitor", Stages: []work.Stage{{ID: "wait", Type: work.StageWait, Wait: &continuous.Spec{Mode: continuous.OnEvent, Predicate: &eventing.Predicate{EventTypes: []string{"signal.start"}}}}}}
		catalog, err := NewCatalog([]work.Template{tpl})
		if err != nil {
			t.Fatal(err)
		}
		h.svc.Catalog = catalog
		w := h.create(tpl.ID, nil)
		h.settle(w.ID, work.StatusWaiting)
		items := admitSignals(t, h, "start", "start")
		if n, err := h.ing.Sweep(h.ctx, 0, 64); n != 2 || err != nil {
			t.Fatal(n, err)
		}
		for i, it := range items {
			d, ok, err := h.store.GetDecision(h.ctx, "t1", it.Record.InboxID)
			if err != nil || !ok || len(d.Wakes) != 2-i || d.WorkID == w.ID || d.Wakes[len(d.Wakes)-1].WorkID != d.WorkID || i == 0 && d.Wakes[0].WorkID != w.ID {
				t.Fatal(i, d, err)
			}
		}
	})
	t.Run("one rejected receipt", func(t *testing.T) {
		h := signalHarness(t)
		items := admitSignals(t, h, "start", "start", "start")
		stmt := fmt.Sprintf("CREATE TRIGGER reject_one BEFORE INSERT ON event_correlation_decisions WHEN NEW.inbox_id='%s' BEGIN SELECT RAISE(ABORT,'injected'); END", items[1].Record.InboxID)
		if _, err := h.store.DB().ExecContext(h.ctx, stmt); err != nil {
			t.Fatal(err)
		}
		if n, err := h.ing.Sweep(h.ctx, 0, 64); n != 2 || err == nil {
			t.Fatal(n, err)
		}
		if r, err := h.store.GetEvent(h.ctx, "t1", items[1].Record.InboxID); err != nil || r.State != eventing.StateFailed || r.WorkID != "" || r.Attempts != 1 {
			t.Fatal(r, err)
		}
		check := func(n int) {
			t.Helper()
			for _, query := range []string{"SELECT hits FROM work_correlations", "SELECT count(*) FROM work_outbox_messages", "SELECT count(*) FROM work_events", "SELECT count(*) FROM event_correlation_decisions"} {
				var count int
				if err := h.store.DB().QueryRowContext(h.ctx, query).Scan(&count); err != nil || count != n {
					t.Fatal(query, count, err)
				}
			}
		}
		check(2)
		if _, err := h.store.DB().ExecContext(h.ctx, "DROP TRIGGER reject_one"); err != nil {
			t.Fatal(err)
		}
		h.clock.Add(time.Minute)
		if n, err := h.ing.Sweep(h.ctx, 0, 64); n != 1 || err != nil {
			t.Fatal(n, err)
		}
		check(3)
	})
}

func TestWorkBatchRoutingChangeDuringPreparation(t *testing.T) {
	h := signalHarness(t)
	items := admitSignals(t, h, "follow", "follow")
	changed, err := eventing.NewRouter(nil)
	if err != nil {
		t.Fatal(err)
	}
	h.ing.Neighbors = func(context.Context, string, string) ([]string, error) { h.ing.Router = changed; return nil, nil }
	if n, err := h.ing.Sweep(h.ctx, 0, 64); n != 0 || !errors.Is(err, eventing.ErrRuleChanged) {
		t.Fatalf("accepted stale routing: %d %v", n, err)
	}
	for _, item := range items {
		if r, err := h.store.GetEvent(h.ctx, "t1", item.Record.InboxID); err != nil || r.State != eventing.StateFailed || r.LastError != "routing_version_mismatch" {
			t.Fatal(r, err)
		}
	}
}
