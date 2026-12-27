package experiment

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/lifecyclehttp"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/workengine"
)

const testToken = "local-integration-token-long-enough"

type fixture struct {
	config         Config
	client         *http.Client
	request        orchestration.LifecycleRequest
	calls, replays atomic.Int64
	corrupt        atomic.Bool
	db             string
}

func setup(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{db: t.TempDir() + "/receipt.db"}
	roots := x509.NewCertPool()
	server := func(h http.HandlerFunc) string {
		s := httptest.NewTLSServer(h)
		roots.AddCert(s.Certificate())
		t.Cleanup(s.Close)
		return s.URL
	}
	f.client = &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}, Timeout: time.Second}
	t.Cleanup(f.client.CloseIdleConnections)
	c := Config{Tenant: "tenant", Actor: "verifier", Subject: "service://ns/api", Target: "deployment://ns/api", TargetUID: "uid", Field: "route", Objective: "errors", ReviewStage: "apply", Query: "service_errors", Path: "/read", Expected: cpkit.HashBytes([]byte("ok")), Samples: 20}
	c.Metrics = server(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"value":[%s,"0.5"]}]}}`, r.URL.Query().Get("time"))
	})
	for i, v := range []string{"bad", "backup", "fixed"} {
		variant := Variant{Value: v, Digest: cpkit.MustHash(v)}
		for j := range 2 {
			unit := fmt.Sprintf("pod-%d-%d", i, j)
			addr := server(func(w http.ResponseWriter, r *http.Request) {
				f.calls.Add(1)
				w.Header().Set("X-Sre-Unit", unit)
				w.Header().Set("X-Sre-Value", v)
				w.Header().Set("X-Sre-Digest", cpkit.MustHash(v))
				if f.corrupt.Load() {
					w.Header().Set("X-Sre-Value", "unknown")
				}
				route := "primary"
				if r.Header.Get("X-Sre-Replay") == "1" {
					route = "fallback"
					w.Header().Set("X-Sre-Exposed", "1")
				}
				w.Header().Set("X-Sre-Route", route)
				if i == 0 {
					w.WriteHeader(503)
				}
				fmt.Fprint(w, "ok")
			})
			variant.URLs = append(variant.URLs, addr)
		}
		c.Variants = append(c.Variants, variant)
	}
	c.Canary = server(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Sre-Target-Uid", "uid")
		w.Header().Set("X-Sre-Version", "v2")
		w.Header().Set("X-Sre-Value", "fixed")
		w.Header().Set("X-Sre-Route", "primary")
		if r.Header.Get("X-Sre-Replay") == "1" {
			f.replays.Add(1)
			w.Header().Set("X-Sre-Route", "fallback")
			w.Header().Set("X-Sre-Exposed", "1")
		}
		fmt.Fprint(w, "ok")
	})
	f.config = c
	now := time.Now().UTC().Truncate(time.Second)
	f.request = orchestration.LifecycleRequest{Tenant: c.Tenant, Actor: c.Actor, WorkID: "work", Generation: 1, ActionID: "action", IntentHash: cpkit.MustHash("intent"), Subject: c.Subject, Target: c.Target, TargetUID: c.TargetUID, Version: "v2", Objective: c.Objective, Diff: action.FieldDiff{Field: c.Field, Before: "bad", After: "backup"}, CreatedAt: now.Add(-time.Minute), DispatchedAt: now.Add(-10 * time.Second), VerifiedAt: now, Fence: 2}
	return f
}
func (f *fixture) start(t *testing.T) *Observer {
	t.Helper()
	o, err := Open(t.Context(), f.config, f.client, testToken, f.db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := o.Close(); err != nil {
			t.Error(err)
		}
	})
	return o
}
func send(t *testing.T, o *Observer, path, key string, v any, want int) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequestWithContext(t.Context(), "POST", "/v1/"+path, bytes.NewReader(data))
	req.Header.Set("Authorization", "Bearer "+testToken)
	req.Header.Set("Idempotency-Key", key)
	rec := httptest.NewRecorder()
	o.ServeHTTP(rec, req)
	if rec.Code != want {
		t.Fatalf("%s got %d want %d %s", path, rec.Code, want, rec.Body)
	}
	if want != 200 {
		return nil
	}
	var reply struct {
		Key    string          `json:"idempotency_key"`
		Result json.RawMessage `json:"result"`
	}
	if json.Unmarshal(rec.Body.Bytes(), &reply) != nil || reply.Key != key || len(reply.Result) == 0 {
		t.Fatal("unbound receipt")
	}
	return reply.Result
}

func TestLifecycleReceipts(t *testing.T) {
	f := setup(t)
	o := f.start(t)
	r := f.request
	r.IdempotencyKey = operationKey(r, "observe")
	var b orchestration.BreachMeasurement
	if json.Unmarshal(send(t, o, "breach", r.IdempotencyKey, r, 200), &b) != nil || b.Ratio != .5 || !b.ObservedAt.Equal(r.DispatchedAt) {
		t.Fatal(b)
	}
	c := evidence.Intervention{Scope: evidence.DecisionScope{TenantID: r.Tenant, WorkID: r.WorkID, Generation: r.Generation}, ActionID: r.ActionID, Target: r.Target, Field: r.Diff.Field, Before: r.Diff.Before, After: r.Diff.After, VerifiedAt: r.VerifiedAt}
	p := evidence.Reproduction{Objective: r.Objective, ObservedRatio: b.Ratio}
	for i := range 2 {
		r.IdempotencyKey = operationKey(r, fmt.Sprintf("pair-%d", i))
		if i == 1 {
			r.Candidate = &action.FieldDiff{Field: "route", Before: "backup", After: "fixed"}
		}
		q := pairRequest{r, orchestration.TrialRequest{Intervention: c, ControlFirst: i == 1}}
		raw := send(t, o, "measure", r.IdempotencyKey, q, 200)
		var m orchestration.TrialMeasurement
		if json.Unmarshal(raw, &m) != nil {
			t.Fatal("trial")
		}
		p.Context, p.Trials[i] = m.Context, m.Trial
		if err := o.Close(); err != nil {
			t.Fatal(err)
		}
		o = f.start(t)
		q.Fence++
		if !bytes.Equal(raw, send(t, o, "measure", r.IdempotencyKey, q, 200)) {
			t.Fatal("changed receipt")
		}
		q.Fence--
		send(t, o, "measure", r.IdempotencyKey, q, 409)
		q.Fence += 2
		q.Version = "drift"
		send(t, o, "measure", r.IdempotencyKey, q, 409)
	}
	if _, err := p.Evidence(c, time.Now()); err != nil || f.calls.Load() != 80 {
		t.Fatal(p, err, f.calls.Load())
	}
}

func TestOneReplayMultipleReturns(t *testing.T) {
	f := setup(t)
	o := f.start(t)
	r := f.request
	r.Diff = action.FieldDiff{Field: "route", Before: "backup", After: "fixed"}
	r.VerificationStart = r.VerifiedAt
	r.IdempotencyKey = operationKey(r, "replay")
	var prev orchestration.FailbackSample
	for i := range 2 {
		r.Fence++
		var v orchestration.FailbackSample
		if json.Unmarshal(send(t, o, "replay", r.IdempotencyKey, r, 200), &v) != nil || !v.Baseline.PrimaryHealthy() || !v.Replay.Protected() || !v.Return.PrimaryHealthy() {
			t.Fatal(v)
		}
		if i == 1 && (v.Replay != prev.Replay || v.Baseline != prev.Baseline || !v.Return.End.After(prev.Return.End)) {
			t.Fatal(v)
		}
		prev = v
	}
	if f.replays.Load() != 20 {
		t.Fatal("live replay repeated")
	}
}

func TestTrialMeasurements(t *testing.T) {
	f := setup(t)
	o := f.start(t)
	for _, m := range []string{outcome.LatencyP95Seconds, outcome.RequestsPerSecond} {
		a, _, err := o.sample(t.Context(), 1, 1, m, false, "test", "")
		if err != nil || a.Measurement == nil || *a.Measurement <= 0 {
			t.Fatal(a, err)
		}
	}
	f.corrupt.Store(true)
	if _, _, err := o.sample(t.Context(), 1, 0, "", false, "test", ""); err == nil {
		t.Fatal("accepted drift")
	}
}
func TestReviewCandidate(t *testing.T) {
	f := setup(t)
	o := f.start(t)
	r := f.request
	for i := range 2 {
		if i == 1 {
			r.Diff = action.FieldDiff{Field: "route", Before: "backup", After: "fixed"}
		}
		key := cpkit.MustHash(i)
		raw := send(t, o, "review", key, map[string]any{"tenant": r.Tenant, "work_id": r.WorkID, "action_id": r.ActionID, "intent_hash": r.IntentHash, "target": r.Target, "target_uid": r.TargetUID, "version": r.Version, "diff": r.Diff, "stage": "apply"}, 200)
		var v workengine.ReviewEvidence
		if json.Unmarshal(raw, &v) != nil || v.Trial == nil {
			t.Fatal(v)
		}
		if i == 0 && !v.Trial.Trial.MitigationComparison("bad", "backup", v.Trial.Exposures) {
			t.Fatal(v)
		}
		if i == 1 && (v.Trial.Failback == nil || !v.Trial.Failback.During.Protected() || !v.Trial.Failback.After.PrimaryHealthy()) {
			t.Fatal(v)
		}
	}
}

func TestObserverRejectsScopeAndInvalidConfiguration(t *testing.T) {
	f := setup(t)
	o := f.start(t)
	for _, change := range []func(c *Config){
		func(c *Config) { c.Samples = 19 },
		func(c *Config) { c.Samples = 257 },
		func(c *Config) { c.Metrics = "http://unsafe.invalid" },
		func(c *Config) { c.Canary = c.Variants[0].URLs[1] },
		func(c *Config) { c.Variants[0].Value = c.Variants[1].Value },
		func(c *Config) { c.Variants[2].URLs[0] = "https://example.invalid/path" },
		func(c *Config) { c.Path = "//other" },
		func(c *Config) { c.Measure = "guess" },
	} {
		raw, err := json.Marshal(f.config)
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		change(&cfg)
		if cfg.valid() {
			t.Fatal("accepted invalid configuration")
		}
	}
	r := f.request
	r.IdempotencyKey = operationKey(r, "observe")
	for _, change := range []func(r *orchestration.LifecycleRequest){
		func(r *orchestration.LifecycleRequest) { r.Tenant = "other" },
		func(r *orchestration.LifecycleRequest) { r.TargetUID = "other" },
		func(r *orchestration.LifecycleRequest) { r.Diff.After = "other" },
		func(r *orchestration.LifecycleRequest) { r.Fence = 0 },
		func(r *orchestration.LifecycleRequest) { r.Measure = "requests_per_second" },
		func(r *orchestration.LifecycleRequest) { r.ActionID = "other" },
		func(r *orchestration.LifecycleRequest) { r.CreatedAt = r.VerifiedAt.Add(time.Minute) },
	} {
		bad := r
		change(&bad)
		send(t, o, "breach", r.IdempotencyKey, bad, 403)
	}
	rec := httptest.NewRecorder()
	o.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/measure", nil))
	if rec.Code != 401 {
		t.Fatal("unauthenticated request")
	}
	send(t, o, "breach", r.IdempotencyKey, json.RawMessage(`{"tenant":"tenant","tenant":"other"}`), 403)
	o.active <- struct{}{}
	send(t, o, "breach", r.IdempotencyKey, r, 429)
	<-o.active
	send(t, o, "observations", cpkit.MustHash("read"), observationRequest{r.Tenant, r.Subject, r.WorkID, r.Environment}, 200)
	if f.calls.Load() != 0 || f.replays.Load() != 0 {
		t.Fatal("observation had side effects")
	}
}

func TestPendingReplayStopsAfterCrash(t *testing.T) {
	f := setup(t)
	o := f.start(t)
	key := cpkit.MustHash("pending")
	if _, run, err := o.store.reserve(t.Context(), key, "request", 1, true); err != nil || !run {
		t.Fatal(err)
	}
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	o = f.start(t)
	if _, run, err := o.store.reserve(t.Context(), key, "request", 2, true); err != errConflict || run {
		t.Fatal("uncertain replay was reissued", err)
	}
	if err := o.store.finish(t.Context(), key, 2, []byte("{}")); err == nil {
		t.Fatal("unrelated lease recorded receipt")
	}
}

func TestObserverHTTPContract(t *testing.T) {
	f := setup(t)
	f.config.Measure = outcome.LatencyP95Seconds
	o := f.start(t)
	s := httptest.NewTLSServer(o)
	defer s.Close()
	ca := t.TempDir() + "/ca.pem"
	token := t.TempDir() + "/token"
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(token, []byte(testToken), 0600); err != nil {
		t.Fatal(err)
	}
	client, err := lifecyclehttp.New(lifecyclehttp.Endpoint{URL: s.URL, CAFile: ca, TokenFile: token})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	r := f.request
	r.Measure = f.config.Measure
	r.IdempotencyKey = operationKey(r, "observe")
	b, err := client.Observe(t.Context(), r)
	if err != nil || b.Measure != r.Measure || b.Value == nil || *b.Value != .5 || b.Ratio != 0 {
		t.Fatal(b, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := client.Observe(ctx, r); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation lost", err)
	}
}

func TestObserverPinsContractAndRejectsUnrelatedReplies(t *testing.T) {
	f := setup(t)
	o := f.start(t)
	f.config.Variants[0].URLs[0] = f.config.Canary
	f.config.Variants[0].Value = "mutated"
	if o.config.Variants[0].Value != "bad" || o.config.Variants[0].URLs[0] == o.config.Canary {
		t.Fatal("operator contract mutated after startup")
	}
	for _, values := range []string{
		`[{"value":[100,"NaN"]}]`,
		`[{"value":[100,"+Inf"]}]`,
		`[{"value":[100,"1.1"]}]`,
		`[{"value":[100,"0.1"]},{"value":[100,"0.5"]}]`,
		`[{"value":[99,"0.5"]}]`,
		`[]`,
	} {
		s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":%s}}`, values)
		}))
		o.config.Metrics = s.URL
		o.client = s.Client()
		_, err := o.observe(t.Context(), time.Unix(100, 0), "trial")
		s.Close()
		if err == nil {
			t.Fatalf("accepted malformed or ambiguous metrics %s", values)
		}
	}
}

func TestObserverCallbackDoesNotRepeatUnknownEffect(t *testing.T) {
	f := setup(t)
	o := f.start(t)
	var calls int
	op := operation{fence: 2, body: "replay", run: func(context.Context, json.RawMessage) (any, error) { calls++; return nil, context.DeadlineExceeded }}
	key := cpkit.MustHash("replay")
	if _, err := o.execute(t.Context(), "replay", key, op); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	op.fence++
	if _, err := o.execute(t.Context(), "replay", key, op); !errors.Is(err, errConflict) || calls != 1 {
		t.Fatal("retried uncertain replay", calls, err)
	}
}
