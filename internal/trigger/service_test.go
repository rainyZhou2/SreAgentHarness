package trigger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/tools"
)

// ---------- fakes ----------

type fakeInbox struct {
	mu       sync.Mutex
	works    map[string]string
	closed   map[string]bool
	reqs     []Event
	evidence []Event
	startErr error
}

func newFakeInbox() *fakeInbox {
	return &fakeInbox{works: map[string]string{}, closed: map[string]bool{}}
}

func (f *fakeInbox) TriggerWork(_ context.Context, tenant, key string) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := f.works[tenant+"/"+key]
	return id, f.closed[id], nil
}

func (f *fakeInbox) IngestTrigger(_ context.Context, req Event) (eventing.Record, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.startErr != nil {
		return eventing.Record{}, false, f.startErr
	}
	key := req.TenantID + "/" + req.ID
	rec := eventing.Record{InboxID: key, State: eventing.StateProcessed}
	if req.AttachTo != "" {
		rec.WorkID = req.AttachTo
		f.evidence = append(f.evidence, req)
		return rec, true, nil
	}
	if id, ok := f.works[key]; ok {
		rec.WorkID = id
		return rec, false, nil
	}
	rec.WorkID = fmt.Sprintf("work-%d", len(f.works)+1)
	f.works[key] = rec.WorkID
	f.reqs = append(f.reqs, req)
	return rec, true, nil
}

func (f *fakeInbox) finish(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed[id] = true
}

type claimRec struct {
	id      string
	runID   string
	hits    int
	expires time.Time
}

type fakeDedup struct {
	mu     sync.Mutex
	now    func() time.Time
	claims map[string]*claimRec
	seq    int
}

func newFakeDedup(now func() time.Time) *fakeDedup {
	return &fakeDedup{now: now, claims: map[string]*claimRec{}}
}

func (d *fakeDedup) ClaimTrigger(_ context.Context, tenantID, key string, window time.Duration, extend bool) (domain.TriggerClaim, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := tenantID + "/" + key
	now := d.now()
	if c, ok := d.claims[k]; ok && now.Before(c.expires) {
		c.hits++
		if extend {
			c.expires = now.Add(window)
		}
		return domain.TriggerClaim{ID: c.id, RunID: c.runID, Hits: c.hits, ExpiresAt: c.expires}, nil
	}
	d.seq++
	c := &claimRec{id: fmt.Sprintf("claim-%d", d.seq), hits: 1, expires: now.Add(window)}
	d.claims[k] = c
	return domain.TriggerClaim{ID: c.id, Fresh: true, Hits: 1, ExpiresAt: c.expires}, nil
}

func (d *fakeDedup) ReleaseTrigger(_ context.Context, tenantID, key, claimID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if c, ok := d.claims[tenantID+"/"+key]; ok && c.id == claimID {
		delete(d.claims, tenantID+"/"+key)
	}
	return nil
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time      { return c.t }
func (c *clock) add(d time.Duration) { c.t = c.t.Add(d) }

func newService(t *testing.T, cfgs ...Config) (*Service, *fakeInbox, *fakeDedup, *clock) {
	t.Helper()
	clk := &clock{t: time.Date(2026, 11, 7, 10, 0, 0, 0, time.UTC)}
	inbox, dedup := newFakeInbox(), newFakeDedup(clk.now)
	s, err := New(cfgs, inbox, dedup, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.Now = clk.now
	return s, inbox, dedup, clk
}

func alertTrigger() Config {
	return Config{
		Name:        "alerts",
		Items:       "payload.alerts",
		Filter:      "item.labels.severity != 'info'",
		Resolve:     "item.status == 'resolved'",
		Goal:        "Investigate ${item.labels.alertname} on ${item.labels.service}",
		Fingerprint: "${item.fingerprint}",
		Services:    []string{"${item.labels.service}"},
		Labels:      map[string]string{"severity": "${item.labels.severity}"},
		Window:      &WindowConfig{Start: "${item.startsAt}", Lookback: tools30m()},
		Mode:        "react",
	}
}

func alert(fp, status, sev string) map[string]any {
	return map[string]any{"fingerprint": fp, "status": status, "startsAt": "2026-11-07T09:50:00Z",
		"labels": map[string]any{"alertname": "HighLatency", "service": "Checkout", "severity": sev}}
}

func deliver(t *testing.T, s *Service, name string, payload any) Result {
	t.Helper()
	b, _ := json.Marshal(payload)
	res, err := s.Handle(context.Background(), "t1", "alertmanager", name, b, http.Header{})
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	return res
}

// ---------- tests ----------

func TestHandleCreatesWorksWithRenderedContext(t *testing.T) {
	s, inbox, _, _ := newService(t, alertTrigger())
	res := deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("a1", "firing", "critical"), alert("a2", "firing", "info")}})
	if len(res.Items) != 2 || res.Items[0].Action != ActionCreated || res.Items[1].Action != ActionFiltered {
		t.Fatalf("results %+v", res.Items)
	}
	if len(inbox.reqs) != 1 {
		t.Fatalf("expected one Work, got %d", len(inbox.reqs))
	}
	req := inbox.reqs[0]
	if req.Goal != "Investigate HighLatency on Checkout" || req.Scheduled || req.Name != "alerts" {
		t.Fatalf("request %+v", req)
	}
	gc := req.Context
	if len(gc.Services) != 1 || gc.Labels["severity"] != "critical" || gc.Mode != "react" || gc.Source != "trigger:alerts" {
		t.Fatalf("context %+v", gc)
	}
	wantStart := time.Date(2026, 11, 7, 9, 20, 0, 0, time.UTC)
	if gc.Window == nil || !gc.Window.Start.Equal(wantStart) {
		t.Fatalf("window %+v, want start %s", gc.Window, wantStart)
	}
	if !strings.HasPrefix(req.ID, "trigger:claim-") {
		t.Fatalf("idempotency key %q", req.ID)
	}
}

func TestHandleDeduplicatesAndInjectsEvidence(t *testing.T) {
	s, inbox, _, clk := newService(t, alertTrigger())
	first := deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("a1", "firing", "critical")}})
	clk.add(time.Minute)
	second := deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("a1", "firing", "critical")}})
	if second.Items[0].Action != ActionDuplicate || second.Items[0].WorkID != first.Items[0].WorkID || second.Items[0].Hits != 2 {
		t.Fatalf("second delivery %+v", second.Items[0])
	}
	if len(inbox.reqs) != 1 || len(inbox.evidence) != 1 {
		t.Fatalf("inbox=%d evidence=%d", len(inbox.reqs), len(inbox.evidence))
	}
	// A resolve event attaches to the Work and never starts one.
	third := deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("a1", "resolved", "critical")}})
	if third.Items[0].Action != ActionResolved || !inbox.evidence[1].Resolved || inbox.evidence[1].AttachTo != first.Items[0].WorkID {
		t.Fatalf("resolve %+v evidence %v", third.Items[0], inbox.evidence)
	}
}

func TestResolveWithoutWorkIsIgnored(t *testing.T) {
	s, inbox, dedup, _ := newService(t, alertTrigger())
	res := deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("zz", "resolved", "critical")}})
	if res.Items[0].Action != ActionIgnored || len(inbox.reqs) != 0 || len(dedup.claims) != 0 {
		t.Fatalf("got %+v inbox=%d claims=%d", res.Items[0], len(inbox.reqs), len(dedup.claims))
	}
}

func TestTerminalWorkStartsNewOccurrence(t *testing.T) {
	s, inbox, _, clk := newService(t, alertTrigger())
	first := deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("a1", "firing", "critical")}})
	inbox.finish(first.Items[0].WorkID)
	clk.add(time.Minute)
	second := deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("a1", "firing", "critical")}})
	if second.Items[0].Action != ActionCreated || second.Items[0].WorkID == first.Items[0].WorkID {
		t.Fatalf("expected a new Work, got %+v", second.Items[0])
	}
}

func TestDedupWindowExpires(t *testing.T) {
	cfg := alertTrigger()
	cfg.Dedup.Window = tools30m()
	s, inbox, _, clk := newService(t, cfg)
	deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("a1", "firing", "critical")}})
	clk.add(31 * time.Minute)
	res := deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("a1", "firing", "critical")}})
	if res.Items[0].Action != ActionCreated || len(inbox.reqs) != 2 {
		t.Fatalf("after the window: %+v inbox=%d", res.Items[0], len(inbox.reqs))
	}
}

func TestAmbiguousInsertRetainsClaim(t *testing.T) {
	s, inbox, dedup, _ := newService(t, alertTrigger())
	inbox.startErr = errors.New("db down")
	res := deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("a1", "firing", "critical")}})
	if res.Items[0].Action != ActionError || len(dedup.claims) != 1 {
		t.Fatalf("got %+v claims=%d", res.Items[0], len(dedup.claims))
	}
	inbox.startErr = nil
	res = deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("a1", "firing", "critical")}})
	if res.Items[0].Action != ActionCreated || inbox.reqs[0].ID != "trigger:claim-1" {
		t.Fatalf("retry: %+v", res.Items[0])
	}
}

func TestRateLimit(t *testing.T) {
	cfg := alertTrigger()
	cfg.RateLimit = RateConfig{PerMinute: 1, Burst: 1}
	s, inbox, _, clk := newService(t, cfg)
	a := deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("a1", "firing", "critical"), alert("a2", "firing", "critical")}})
	if a.Items[0].Action != ActionCreated || a.Items[1].Action != ActionRateLimited {
		t.Fatalf("results %+v", a.Items)
	}
	clk.add(time.Minute)
	b := deliver(t, s, "alerts", map[string]any{"alerts": []any{alert("a2", "firing", "critical")}})
	if b.Items[0].Action != ActionCreated || len(inbox.reqs) != 2 {
		t.Fatalf("after refill %+v", b.Items)
	}
}

func TestSignatureAndTenantScope(t *testing.T) {
	cfg := alertTrigger()
	cfg.SecretEnv = "TEST_TRIGGER_SECRET"
	cfg.Tenant = "t1"
	t.Setenv("TEST_TRIGGER_SECRET", "s3cret")
	s, _, _, _ := newService(t, cfg)
	body := []byte(`{"alerts":[]}`)
	ctx := context.Background()
	if _, err := s.Handle(ctx, "t1", "a", "alerts", body, http.Header{}); !errors.Is(err, ErrSignature) {
		t.Fatalf("missing signature: %v", err)
	}
	h := http.Header{}
	h.Set("X-Harness-Signature", Sign("wrong", body))
	if _, err := s.Handle(ctx, "t1", "a", "alerts", body, h); !errors.Is(err, ErrSignature) {
		t.Fatalf("bad signature: %v", err)
	}
	h.Set("X-Harness-Signature", Sign("s3cret", body))
	if _, err := s.Handle(ctx, "t1", "a", "alerts", body, h); err != nil {
		t.Fatalf("valid signature: %v", err)
	}
	if _, err := s.Handle(ctx, "t2", "a", "alerts", body, h); !errors.Is(err, ErrUnknownTrigger) {
		t.Fatalf("other tenant must not see the trigger: %v", err)
	}
	if got := s.List("t2"); len(got) != 0 {
		t.Fatalf("List(t2) = %+v", got)
	}
	if got := s.List("t1"); len(got) != 1 || !got[0].Signed {
		t.Fatalf("List(t1) = %+v", got)
	}
	t.Setenv("TEST_TRIGGER_SECRET", "")
	if _, err := s.Handle(ctx, "t1", "a", "alerts", body, h); !errors.Is(err, ErrMisconfigured) {
		t.Fatalf("unset secret: %v", err)
	}
}

func TestPayloadErrors(t *testing.T) {
	s, _, _, _ := newService(t, alertTrigger())
	ctx := context.Background()
	if _, err := s.Handle(ctx, "t1", "a", "alerts", []byte("{"), nil); !errors.Is(err, ErrPayload) {
		t.Fatalf("invalid JSON: %v", err)
	}
	if _, err := s.Handle(ctx, "t1", "a", "nope", []byte("{}"), nil); !errors.Is(err, ErrUnknownTrigger) {
		t.Fatalf("unknown: %v", err)
	}
	many := make([]any, MaxItems+1)
	for i := range many {
		many[i] = alert(fmt.Sprint(i), "firing", "critical")
	}
	b, _ := json.Marshal(map[string]any{"alerts": many})
	if _, err := s.Handle(ctx, "t1", "a", "alerts", b, nil); !errors.Is(err, ErrPayload) {
		t.Fatalf("fan-out limit: %v", err)
	}
}

func TestConfigValidation(t *testing.T) {
	bad := []Config{
		{Name: "Bad Name", Goal: "x"},
		{Name: "nogoal"},
		{Name: "expr", Goal: "x", Filter: "item.(("},
		{Name: "sched", Goal: "x", Schedule: &ScheduleConfig{Interval: tools30m()}},                                 // no tenant
		{Name: "sched2", Goal: "x", Tenant: "t", Items: "payload", Schedule: &ScheduleConfig{Interval: tools30m()}}, // items on a schedule
	}
	for _, c := range bad {
		if _, err := New([]Config{c}, newFakeInbox(), newFakeDedup(time.Now), nil); err == nil {
			t.Errorf("config %+v should be rejected", c)
		}
	}
	if _, err := New([]Config{{Name: "a", Goal: "x"}, {Name: "a", Goal: "y"}}, newFakeInbox(), newFakeDedup(time.Now), nil); err == nil {
		t.Error("duplicate names should be rejected")
	}
}

func TestSchedulesFireOncePerBucket(t *testing.T) {
	cfg := Config{Name: "patrol", Tenant: "t1", Goal: "Daily review at ${bucket}",
		Schedule: &ScheduleConfig{Interval: toolsDur(time.Hour)}}
	s, inbox, _, clk := newService(t, cfg)
	ctx := context.Background()
	s.fireSchedules(ctx)
	s.fireSchedules(ctx) // a second replica in the same bucket
	if len(inbox.reqs) != 1 || !inbox.reqs[0].Scheduled {
		t.Fatalf("inbox %+v", inbox.reqs)
	}
	clk.add(time.Hour)
	s.fireSchedules(ctx)
	if len(inbox.reqs) != 2 {
		t.Fatalf("next bucket: %d inbox", len(inbox.reqs))
	}
	if _, err := s.Handle(ctx, "t1", "a", "patrol", []byte("{}"), nil); !errors.Is(err, ErrUnknownTrigger) {
		t.Fatalf("schedules are not deliverable: %v", err)
	}
}

func TestParseTime(t *testing.T) {
	want := time.Date(2026, 11, 7, 9, 0, 0, 0, time.UTC)
	for _, s := range []string{"2026-11-07T09:00:00Z", fmt.Sprint(want.Unix()), fmt.Sprint(want.UnixMilli())} {
		got, ok := parseTime(s)
		if !ok || !got.Equal(want) {
			t.Errorf("parseTime(%q) = %s %v", s, got, ok)
		}
	}
	for _, s := range []string{"", "0001-01-01T00:00:00Z", "soon"} {
		if _, ok := parseTime(s); ok {
			t.Errorf("parseTime(%q) should fail", s)
		}
	}
}

func TestAPIStatusCodes(t *testing.T) {
	s, _, _, _ := newService(t, alertTrigger())
	mux := http.NewServeMux()
	(&API{Service: s}).Register(mux)
	call := func(name, body string, authed bool) int {
		req := httptest.NewRequest(http.MethodPost, "/api/triggers/"+name, strings.NewReader(body))
		if authed {
			req = req.WithContext(auth.WithPrincipal(req.Context(), auth.Principal{Tenant: "t1", Subject: "am"}))
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code
	}
	if c := call("alerts", `{"alerts":[]}`, false); c != http.StatusUnauthorized {
		t.Errorf("unauthenticated: %d", c)
	}
	if c := call("nope", `{}`, true); c != http.StatusNotFound {
		t.Errorf("unknown: %d", c)
	}
	if c := call("alerts", `{`, true); c != http.StatusBadRequest {
		t.Errorf("bad payload: %d", c)
	}
	if c := call("alerts", `{"alerts":[{"fingerprint":"x","status":"firing","labels":{"alertname":"A","service":"s","severity":"page"}}]}`, true); c != http.StatusAccepted {
		t.Errorf("accepted: %d", c)
	}
}

func toolsDur(d time.Duration) tools.Duration { return tools.Duration(d) }
func tools30m() tools.Duration                { return toolsDur(30 * time.Minute) }

func TestWebhookWithoutDedupKeepsIdenticalItemsDistinct(t *testing.T) {
	cfg := alertTrigger()
	cfg.Dedup.Disabled = true
	s, inbox, _, _ := newService(t, cfg)
	item := alert("one", "firing", "critical")
	r := deliver(t, s, "alerts", map[string]any{"alerts": []any{item, item, alert("one", "resolved", "critical")}})
	if len(inbox.reqs) != 2 || r.Items[0].Action != ActionCreated || r.Items[1].Action != ActionCreated ||
		r.Items[0].WorkID == r.Items[1].WorkID || r.Items[2].Action != ActionIgnored {
		t.Fatalf("delivery=%+v requests=%+v", r, inbox.reqs)
	}
}

func TestPreUpgradeClaimSuppressesDuplicateUntilExpiry(t *testing.T) {
	s, inbox, dedup, clk := newService(t, alertTrigger())
	dedup.claims["t1/alerts:"+shortHash("one")] = &claimRec{id: "old", runID: "existing-run", expires: clk.now().Add(time.Minute)}
	body := map[string]any{"alerts": []any{alert("one", "firing", "critical")}}
	item := deliver(t, s, "alerts", body).Items[0]
	if item.Action != ActionDuplicate || item.RunID != "existing-run" || len(inbox.reqs) != 0 {
		t.Fatalf("before expiry: %+v", item)
	}
	clk.add(time.Minute)
	item = deliver(t, s, "alerts", body).Items[0]
	if item.Action != ActionCreated || item.WorkID == "" || item.RunID != "" {
		t.Fatalf("after expiry: %+v", item)
	}
}

func TestConcurrentDeliveryUsesOneOccurrence(t *testing.T) {
	s, inbox, _, _ := newService(t, alertTrigger())
	body, err := json.Marshal(map[string]any{"alerts": []any{alert("one", "firing", "critical")}})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			result, err := s.Handle(t.Context(), "t1", "alertmanager", "alerts", body, nil)
			if err != nil || len(result.Items) != 1 || result.Items[0].WorkID != "work-1" {
				t.Errorf("delivery=%+v err=%v", result, err)
			}
		})
	}
	wg.Wait()
	if len(inbox.reqs) != 1 {
		t.Fatalf("created %d Works", len(inbox.reqs))
	}
}
