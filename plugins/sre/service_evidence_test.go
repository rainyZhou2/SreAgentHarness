package sre

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/outcome"
)

func TestAlertmanagerDoesNotInventSymptomTimes(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		stamp    string
		inferred bool
	}{
		{"", true}, {"2026-01-01T13:00:00Z", true}, {"2026-01-01T11:59:00Z", false},
	} {
		stamp := ""
		if tc.stamp != "" {
			stamp = `,"startsAt":"` + tc.stamp + `"`
		}
		raw := []byte(fmt.Sprintf(`{"alerts":[{"labels":{"service":"checkout"},"status":"firing"%s}]}`, stamp))
		events, err := (&alertmanager{}).normalize(t.Context(), "shop", nil, raw, now)
		if err != nil || len(events) != 1 {
			t.Fatal(err)
		}
		if err := events[0].Normalize(now); err != nil {
			t.Fatal(err)
		}
		if events[0].OccurredAtInferred != tc.inferred {
			t.Errorf("timestamp %q inferred=%t", tc.stamp, events[0].OccurredAtInferred)
		}
	}
}

func TestTraceSummaryDistinguishesRootFromSlowestAndMarksErrorSpan(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":[{"traceID":"abc","processes":{"a":{"serviceName":"checkout"},"b":{"serviceName":"inventory"}},"spans":[
 {"spanID":"1","processID":"a","operationName":"GET","startTime":1000,"duration":2000},
 {"spanID":"2","processID":"b","operationName":"stock","references":[{"refType":"CHILD_OF","spanID":"1"}],"startTime":1100,"duration":2200,"tags":[{"key":"otel.status_code","value":"ERROR"}]}
 ]}]}`)
	})
	o, err := newOTel(OTelConfig{HTTPConfig: capability.HTTPConfig{URL: srv.URL}})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := o.toolTraces(t.Context(), "", json.RawMessage(`{"service":"checkout"}`))
	if err != nil {
		t.Fatal(err)
	}
	var resp struct {
		Traces []struct {
			Root    string
			Error   bool
			Slowest []struct{ Error bool }
		}
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Traces) != 1 || resp.Traces[0].Root != "checkout GET" || !resp.Traces[0].Error || len(resp.Traces[0].Slowest) != 2 || !resp.Traces[0].Slowest[0].Error || resp.Traces[0].Slowest[1].Error {
		t.Fatalf("wrong root or fault evidence: %s", raw)
	}
}

func TestTraceRecoveryRequiresCurrentTargetSpans(t *testing.T) {
	for _, tc := range []struct {
		name, service string
		start         int
		usable        bool
	}{
		{"current", "checkout", 1190, true}, {"stale", "checkout", 799, false}, {"other", "inventory", 1190, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{"data":[{"traceID":"a","processes":{"p":{"serviceName":"%s"}},"spans":[{"processID":"p","startTime":%d,"duration":1}]}]}`, tc.service, tc.start*1000000)
			})
			o, err := newOTel(OTelConfig{HTTPConfig: capability.HTTPConfig{URL: srv.URL}, Namespace: "prod"})
			if err != nil {
				t.Fatal(err)
			}
			res, err := o.QueryRange(t.Context(), outcome.MetricQuery{Query: "trace_error_ratio", TargetRef: "service://prod/checkout", Start: time.Unix(1140, 0), End: time.Unix(1200, 0)})
			if (err == nil && len(res.Samples) == 1) != tc.usable {
				t.Errorf("evidence=%+v err=%v", res, err)
			}
		})
	}
}

func TestTraceRecoveryUsesOverlappingObservations(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		end, err := strconv.ParseInt(r.URL.Query().Get("end"), 10, 64)
		if err != nil {
			t.Error(err)
		}
		fmt.Fprintf(w, `{"data":[{"traceID":"%d","processes":{"p":{"serviceName":"checkout"}},"spans":[{"processID":"p","startTime":%d,"duration":1000}]}]}`, end, end-1000000)
	})
	o, err := newOTel(OTelConfig{HTTPConfig: capability.HTTPConfig{URL: srv.URL}})
	if err != nil {
		t.Fatal(err)
	}
	evaluator := outcome.Evaluator{Metrics: outcome.MetricSourceMap{"otel": o}}
	spec := outcome.Spec{StableFor: cpkit.Duration(30 * time.Second), AllOf: []outcome.Objective{{
		ID: "errors", Kind: outcome.KindMetric, Window: cpkit.Duration(30 * time.Second), Freshness: cpkit.Duration(25 * time.Second),
		Metric: &outcome.MetricExpr{Source: "otel", Query: "trace_error_ratio", Operator: "<=", Threshold: .01},
	}}}
	if err := spec.Normalize(); err != nil {
		t.Fatal(err)
	}
	in := outcome.Input{Now: time.Unix(1800, 0), DefaultTarget: "service://prod/checkout"}
	for i := range 5 {
		ev := evaluator.Evaluate(t.Context(), spec, in)
		if ev.ObservedThrough == nil || !ev.ObservedThrough.Equal(in.Now.Add(-time.Second)) {
			t.Errorf("observation timestamp = %v", ev.ObservedThrough)
		}
		if (ev.Verdict == outcome.Satisfied) != (i == 4) {
			t.Fatalf("poll %d: %s %v", i, ev.Verdict, ev.Reasons)
		}
		in.Previous = &ev
		in.Now = in.Now.Add(8 * time.Second)
	}
	in.Now = in.Now.Add(time.Minute)
	if ev := evaluator.Evaluate(t.Context(), spec, in); ev.Verdict != outcome.Inconclusive {
		t.Fatal("observation gap carried stabilization")
	}
}

func TestRootTraceRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, service, extra string
		want                 float64
	}{
		{"handled", "checkout", "", 0},
		{"outward failure", "checkout", `,"tags":[{"key":"error","value":true}]`, 1},
		{"unrelated root", "another", "", -1},
		{"no root", "checkout", `,"references":[{"refType":"CHILD_OF"}]`, -1},
		{"ambiguous root", "checkout", `},{"spanID":"3","processID":"a","startTime":1190000000,"duration":100`, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{"data":[{"traceID":"t1","processes":{"a":{"serviceName":"%s"},"b":{"serviceName":"checkout"}},"spans":[{"spanID":"1","processID":"a","startTime":1190000000,"duration":100%s},{"spanID":"2","processID":"b","startTime":1190000001,"references":[{"refType":"CHILD_OF"}],"tags":[{"key":"otel.status_code","value":"ERROR"}]}]}]}`, tc.service, tc.extra)
			})
			o, err := newOTel(OTelConfig{HTTPConfig: capability.HTTPConfig{URL: srv.URL}, Namespace: "prod"})
			if err != nil {
				t.Fatal(err)
			}
			q := outcome.MetricQuery{Query: "trace_root_error_ratio", TargetRef: "service://prod/checkout", Start: time.Unix(1140, 0), End: time.Unix(1200, 0)}
			res, err := o.QueryRange(t.Context(), q)
			if tc.want < 0 {
				if err == nil {
					t.Fatal("missing root accepted")
				}
				return
			}
			if err != nil || len(res.Samples) != 1 || res.Samples[0].V != tc.want {
				t.Fatal(res, err)
			}
			q.Query = "trace_error_ratio"
			res, err = o.QueryRange(t.Context(), q)
			if err != nil || len(res.Samples) != 1 || res.Samples[0].V != 1 {
				t.Fatal("lost dependency error", res, err)
			}
		})
	}
}
