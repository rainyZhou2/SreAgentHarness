package sre

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/outcome"
)

func inferenceWithTransport(t *testing.T, s InferenceService, rt kubeRoundTrip) *inference {
	t.Helper()
	caps, err := newAIInfra(AIInfraConfig{Prometheus: capability.HTTPConfig{URL: "http://prom.test", HTTP: &http.Client{Transport: rt}}, Inference: []InferenceService{s}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return caps[0].(*inference)
}

func TestInferenceIngressRequiresCompleteValidRange(t *testing.T) {
	s := ingressTestService(IngressModeEnforce, IngressStratum{ID: "west", Selector: `region="west"`})
	now := time.Unix(1800000000, 123)
	for _, fault := range []string{"healthy", "gap", "duplicate", "invalid-ratio", "nonfinite", "warning", "missing", "regional-breach", "low-demand", "negative-demand"} {
		t.Run(fault, func(t *testing.T) {
			i := inferenceWithTransport(t, s, func(r *http.Request) (*http.Response, error) {
				args := r.URL.Query()
				expr := args.Get("query")
				region := strings.Contains(expr, `region="west"`)
				if region && (!strings.Contains(expr, "max(timestamp(") || !strings.Contains(expr, "gateway_requests_total{"+s.Selector+"}")) {
					t.Error("regional recovery needs a clock bound and consistency with service counters")
				}
				var points []string
				warnings := ""
				for at := now.Unix() - 600; at <= now.Unix(); at += 15 {
					v := "0.01"
					if strings.Contains(expr, "gateway_") {
						v = "2"
						if strings.Contains(expr, "gateway_satisfied") {
							v = "1"
						} else if fault == "low-demand" {
							v = "0.5"
						} else if fault == "negative-demand" {
							v = "-1"
						}
					}
					if region && fault == "missing" {
						continue
					}
					if region && at == now.Unix()-30 {
						switch fault {
						case "gap":
							continue
						case "duplicate":
							atCopy := at - 15
							points = append(points, fmt.Sprintf(`[%d,"1"]`, atCopy))
							continue
						case "invalid-ratio":
							v = "1.01"
						case "nonfinite":
							v = "NaN"
						case "warning":
							warnings = `"warnings":["partial response"],`
						case "regional-breach":
							v = "0.5"
						}
					}
					points = append(points, fmt.Sprintf(`[%d,"%s"]`, at, v))
				}
				return kubeResponse(200, fmt.Sprintf(`{"status":"success",%s"data":{"resultType":"matrix","result":[{"values":[%s]}]}}`, warnings, strings.Join(points, ",")))
			})
			e := outcome.Evaluator{Metrics: outcome.MetricSourceMap{"inference": i}}
			spec := i.EventGoals()[0].Success
			if err := spec.Normalize(); err != nil {
				t.Fatal(err)
			}
			got := e.Evaluate(t.Context(), spec, outcome.Input{Now: now})
			want := outcome.Inconclusive
			switch fault {
			case "healthy":
				want = outcome.Satisfied
			case "regional-breach", "low-demand":
				want = outcome.NotSatisfied
			}
			if got.RawVerdict != want {
				t.Fatalf("want %s, got %s %v", want, got.RawVerdict, got.Reasons)
			}
		})
	}
}

func TestInferenceIngressPreflightConsistency(t *testing.T) {
	s := ingressTestService(IngressModeEnforce, IngressStratum{ID: "west", Selector: `region="west"`}, IngressStratum{ID: "optional", Selector: `tier="optional"`, Optional: true})
	for _, fault := range []string{"healthy", "degraded", "partial", "stale-result", "future-scrape", "excess-demand", "excess-satisfied", "excess-failures", "invalid", "low", "zero"} {
		t.Run(fault, func(t *testing.T) {
			i := inferenceWithTransport(t, s, func(r *http.Request) (*http.Response, error) {
				args := r.URL.Query()
				expr := args.Get("query")
				if strings.Contains(expr, "optional") {
					t.Fatal("optional slice must not gate writes")
				}
				ts, err := strconv.ParseInt(args.Get("time"), 10, 64)
				if err != nil {
					t.Fatal(err)
				}
				warnings := ""
				v := "100"
				region := strings.Contains(expr, "west")
				switch {
				case strings.Contains(expr, "timestamp("):
					v = fmt.Sprint(ts)
					if fault == "future-scrape" && strings.Contains(expr, "max(timestamp(") {
						v = fmt.Sprint(ts + 90)
					}
				case strings.Contains(expr, "satisfied"):
					v = "0.995"
					if fault == "degraded" {
						v = "0.7"
					}
					if region {
						switch fault {
						case "partial":
							warnings = `"warnings":["partial response"],`
						case "stale-result":
							ts -= 120
						case "excess-satisfied":
							v = "1"
						case "excess-failures":
							v = "0.5"
						case "invalid":
							v = "1.1"
						}
					}
				case region:
					v = "20"
					switch fault {
					case "excess-demand":
						v = "101"
					case "excess-satisfied":
						v = "100"
					case "low":
						v = "0.99"
					case "zero":
						v = "0"
					}
				}
				return kubeResponse(200, fmt.Sprintf(`{"status":"success",%s"data":{"resultType":"vector","result":[{"value":[%d,"%s"]}]}}`, warnings, ts, v))
			})
			for _, scaleIn := range []bool{false, true} {
				err := i.p.checkIngress(t.Context(), i.byRef[s.Ref].Ingress, scaleIn)
				allowed := fault == "healthy" || fault == "degraded" && !scaleIn
				if allowed && err != nil || !allowed && !errors.Is(err, action.ErrNotApplied) {
					t.Errorf("scaleIn=%v allowed=%v error=%v", scaleIn, allowed, err)
				}
			}
		})
	}
}

func TestInferenceIncidentGoalsFollowTrigger(t *testing.T) {
	for _, tpl := range (&inference{}).WorkTemplates() {
		for _, stage := range tpl.Stages {
			if stage.Run == nil {
				continue
			}
			goal := stage.Run.Goal
			if !strings.Contains(goal, "TPOT") || !strings.Contains(goal, "stream") || !strings.Contains(goal, "${goal.intent}") {
				t.Errorf("%s/%s does not follow the actual SLO trigger", tpl.ID, stage.ID)
			}
		}
	}
}

func TestInferenceReadOnlyAssessmentRejectsIngressFailure(t *testing.T) {
	s := ingressTestService(IngressModeEnforce)
	i := inferenceWithTransport(t, s, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/api/v1/query_range" {
			return kubeResponse(200, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
		}
		return kubeResponse(200, `{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"0.02"]}]}}`)
	})
	_, err := i.assessServing(t.Context(), i.byRef[s.Ref])
	if err == nil || !strings.Contains(err.Error(), "ingress") {
		t.Fatalf("expected ingress validation before capacity estimate, got %v", err)
	}
}
