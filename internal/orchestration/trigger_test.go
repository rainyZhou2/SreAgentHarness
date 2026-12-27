package orchestration

import (
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/trigger"
	"go-sre-harness/internal/work"
)

func TestTriggerInboxPinsInputAndAttachesUntrustedEvidence(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	claims, err := localstore.Open(filepath.Join(t.TempDir(), "claims.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer claims.Close()
	cfg := trigger.Config{Name: "latency-page", Tenant: "t1", Goal: "Investigate ${item.service}",
		Fingerprint: "${item.key}", Services: []string{"${item.service}", "service://db"},
		Incident: "INC-42", Resolve: "item.status == 'resolved'", SecretEnv: "TEST_TRIGGER_SIGNATURE",
		Profile: trigger.ProfileRef{ID: "diagnose", Version: 12}, Mode: "react",
		Window: &trigger.WindowConfig{Lookback: tools.Duration(time.Hour)},
		Labels: map[string]string{"severity": "critical", "work_id": "fake", SnapshotLabel: "fake"}}
	t.Setenv(cfg.SecretEnv, "local-test")
	s, err := trigger.New([]trigger.Config{cfg}, h.ing, claims, quiet)
	if err != nil {
		t.Fatal(err)
	}
	s.Now = h.clock.Now
	deliver := func(status string) trigger.ItemResult {
		body := []byte(`{"key":"p99","service":"checkout","status":"` + status + `","attach_to":"other","profile":{"id":"fake"}}`)
		headers := http.Header{}
		headers.Set("X-Harness-Signature", trigger.Sign("local-test", body))
		r, err := s.Handle(h.ctx, "t1", "operator", cfg.Name, body, headers)
		if err != nil || len(r.Items) != 1 {
			t.Fatalf("delivery=%+v err=%v", r, err)
		}
		return r.Items[0]
	}
	now := h.clock.Now()
	first := deliver("firing")
	if first.Action != trigger.ActionCreated || first.InboxID == "" || first.WorkID == "" || first.RunID != "" || len(h.runs.order) != 0 {
		t.Fatalf("first=%+v runs=%v", first, h.runs.order)
	}
	rec, err := h.store.GetEvent(h.ctx, "t1", first.InboxID)
	if err != nil || !rec.Envelope.Trigger || rec.Envelope.Source != "trigger:latency-page" || rec.WorkID != first.WorkID || rec.Envelope.SubjectRef != "service://checkout" {
		t.Fatalf("rec=%+v err=%v", rec, err)
	}
	if err := h.ing.Process(h.ctx, rec); err != nil {
		t.Fatal(err)
	}
	for _, status := range []string{"firing", "resolved", "resolved"} {
		item := deliver(status)
		if item.WorkID != first.WorkID || item.InboxID == first.InboxID || item.InboxID == "" || status == "firing" && item.Action != trigger.ActionDuplicate || status == "resolved" && item.Action != trigger.ActionResolved {
			t.Fatalf("status=%s item=%+v", status, item)
		}
	}
	evs, err := h.store.ListEvidence(h.ctx, "t1", first.WorkID, 10)
	if err != nil || len(evs) != 2 || evs[0].Quality != evidence.QualityInjected || evs[0].Usable() || evs[1].Usable() {
		t.Fatalf("evidence=%+v err=%v", evs, err)
	}
	ws, err := h.store.ListWorks(h.ctx, work.Filter{TenantID: "t1"})
	if err != nil || len(ws) != 1 || ws[0].SourceEvent != first.InboxID || ws[0].OwnerActor != "operator" {
		t.Fatalf("works=%+v err=%v", ws, err)
	}
	if _, err := h.store.PurgeEvents(h.ctx, now.Add(time.Hour), cpsql.InboxRetention{Payload: time.Minute}); err != nil {
		t.Fatal(err)
	}
	h.clock.Add(time.Minute)
	h.settle(first.WorkID, work.StatusWaiting)
	if len(h.runs.order) != 1 {
		t.Fatalf("runs=%v", h.runs.order)
	}
	req := h.runs.runs[h.runs.order[0]].req
	if req.WorkID != first.WorkID || req.Source != "trigger:latency-page" || req.ProfileID != cfg.Profile.ID || req.ProfileVersion != cfg.Profile.Version ||
		req.Mode != cfg.Mode || req.Incident != cfg.Incident || !req.ReceivedAt.Equal(now) || req.Window == nil || !req.Window.Start.Equal(now.Add(-time.Hour)) ||
		strings.Join(req.Services, ",") != "checkout,service://db" || req.Labels["severity"] != "critical" || req.Labels["work_id"] != first.WorkID ||
		req.Labels[SnapshotLabel] == "fake" || !strings.Contains(req.Goal, "Investigate checkout") {
		t.Fatalf("run=%+v", req)
	}
}

func TestPendingScheduleRecoveredByInboxSweep(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	now := h.clock.Now()
	e := trigger.Event{ID: "schedule:patrol:123", Name: "patrol", Scheduled: true, TenantID: "t1", ActorID: "schedule:patrol",
		Goal: "Review", Context: domain.GoalContext{ReceivedAt: now, Source: "trigger:patrol", Window: &domain.TimeWindow{Start: now.Add(-time.Hour), End: now}}}
	payload, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	env := eventing.Envelope{TenantID: "t1", ID: e.ID, Type: "trigger.schedule", Source: e.Context.Source, SubjectRef: "trigger://patrol", Payload: payload, Trigger: true}
	if err := env.Normalize(now); err != nil {
		t.Fatal(err)
	}
	rec, created, err := h.store.InsertEvent(h.ctx, env, now)
	if err != nil || !created {
		t.Fatal(err)
	}
	if count, err := h.ing.Sweep(h.ctx, 0, 10); err != nil || count != 1 {
		t.Fatalf("sweep=%d err=%v", count, err)
	}
	e.Goal = "Changed during retry"
	got, created, err := h.ing.IngestTrigger(h.ctx, e)
	if err != nil || created || got.WorkID == "" || got.InboxID != rec.InboxID || got.State != eventing.StateProcessed {
		t.Fatalf("replayed %+v created=%t err=%v", got, created, err)
	}
	w, err := h.store.GetWork(h.ctx, "t1", got.WorkID)
	if err != nil || w.Kind != work.KindRoutine || w.Goal.Description != "Review" || w.Template.Stages[0].Run.Trigger.Window.End != now {
		t.Fatalf("schedule work=%+v err=%v", w, err)
	}
}

func TestUntrustedEventsCannotUseTriggerRoute(t *testing.T) {
	h := newHarness(t, domain.RiskR1)
	env := eventing.Envelope{ID: "x", TenantID: "t1", Source: "trigger:alerts", Type: "trigger.webhook", SubjectRef: "service://checkout", Payload: json.RawMessage(`{"profile":{"id":"bad"}}`)}
	for _, marker := range []bool{false, true} {
		env.Trigger = marker
		if marker {
			env.Source = "normal"
		}
		if _, _, err := h.ing.Ingest(h.ctx, env); !errors.Is(err, eventing.ErrInvalid) {
			t.Fatalf("marker %t accepted: %v", marker, err)
		}
	}
	if recs, err := h.store.ListEvents(h.ctx, cpsql.EventFilter{TenantID: "t1"}); err != nil || len(recs) != 0 {
		t.Fatalf("spoofed inbox rows=%v err=%v", recs, err)
	}
}
