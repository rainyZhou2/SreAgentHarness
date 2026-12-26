package workbench

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/reliability"
)

func reliabilityStudy() ReliabilityStudy {
	s := ReliabilityStudy{TuningTrafficHashes: []string{}, Service: "service://prod/chat", Baseline: "planner.v1", Candidate: "planner.v2", Strata: []string{"normal", "peak"}, Minimum: Minimum{Pairs: 2, Requests: 200, Reviewed: 4, Incidents: 2}}
	for _, origin := range []string{"historical", "isolated_load"} {
		for _, stratum := range s.Strata {
			for i := range 2 {
				id := fmt.Sprintf("%s-%s-%d", origin, stratum, i)
				run := func(policy string) PolicyRun {
					return PolicyRun{ID: id + "-" + policy, Policy: policy, TrafficHash: cpkit.HashBytes([]byte(id)), Measurement: reliability.Measurement{
						Traffic: reliability.Traffic{Requests: 100, Good: 95}, ImpactSeconds: new(int64(120)), GPUCostMicros: new(int64(950000)), GPUSeconds: new(int64(600)), ReadySeconds: new(int64(45)),
						Review: &reliability.Review{Alerts: 2, Reviewed: 2, FalsePositives: 1, Incidents: 1, Interventions: 1, Repeats: 1}}}
				}
				p := PolicyPair{Origin: origin, Stratum: stratum, Seconds: 600, Baseline: run(s.Baseline), Candidate: run(s.Candidate)}
				*p.Candidate.ImpactSeconds = 60
				p.Candidate.Review.Repeats = 0
				s.Pairs = append(s.Pairs, p)
			}
		}
	}
	return s
}

func TestReliabilityComparison(t *testing.T) {
	s := reliabilityStudy()
	r, err := CompareReliability(t.Context(), s)
	if err != nil || r.Decision != "review" || len(r.Groups) != 4 || *r.Overall.Delta.ImpactMinutes != -8 || *r.Overall.Delta.Repeats != -8 || *r.Overall.Baseline.USDPerGood != .01 {
		t.Fatalf("%+v %v", r, err)
	}
	for _, tc := range []struct {
		reason string
		change func(*ReliabilityStudy)
	}{
		{"duplicate_alerts", func(s *ReliabilityStudy) { s.Pairs[0].Candidate.Review.DuplicateAlerts++ }},
		{"false_positives", func(s *ReliabilityStudy) {
			v := s.Pairs[0].Candidate.Review
			v.Alerts, v.Reviewed, v.FalsePositives = 6, 6, 2
		}},
		{"interventions", func(s *ReliabilityStudy) { v := s.Pairs[0].Candidate.Review; v.Incidents, v.Interventions = 3, 2 }},
		{"insufficient_pairs", func(s *ReliabilityStudy) { s.Pairs = s.Pairs[4:] }},
		{"incomplete_review", func(s *ReliabilityStudy) { s.Pairs[0].Candidate.Review.Reviewed-- }},
		{"missing_metrics", func(s *ReliabilityStudy) { s.Pairs[0].Candidate.GPUCostMicros = nil }},
		{"insufficient_samples", func(s *ReliabilityStudy) { s.Minimum.Incidents++ }},
		{"impact_minutes", func(s *ReliabilityStudy) { *s.Pairs[0].Candidate.ImpactSeconds = 200 }},
		{"false_positive_rate", func(s *ReliabilityStudy) { s.Pairs[0].Candidate.Review.FalsePositives++ }},
		{"usd_per_good_request", func(s *ReliabilityStudy) { *s.Pairs[0].Candidate.GPUCostMicros += 100000 }},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			s := reliabilityStudy()
			tc.change(&s)
			r, err := CompareReliability(t.Context(), s)
			if err != nil || r.Decision != "hold" || !slices.Contains(r.Groups[0].Blockers, tc.reason) {
				t.Fatalf("%+v %v", r, err)
			}
		})
	}
}

func TestReliabilityUnmatched(t *testing.T) {
	for _, change := range []func(*ReliabilityStudy){
		func(s *ReliabilityStudy) { s.Pairs[1] = s.Pairs[0] },
		func(s *ReliabilityStudy) { s.Pairs[0].Origin = "live" },
		func(s *ReliabilityStudy) { s.Pairs[0].Candidate.TrafficHash = s.Pairs[1].Baseline.TrafficHash },
		func(s *ReliabilityStudy) { s.Pairs[0].Candidate.ID = s.Pairs[0].Baseline.ID },
		func(s *ReliabilityStudy) { s.Pairs[0].Candidate.Requests++ },
		func(s *ReliabilityStudy) { s.Pairs[0].Candidate.Policy = s.Baseline },
		func(s *ReliabilityStudy) { s.Strata = []string{"normal"} },
		func(s *ReliabilityStudy) { s.Minimum.Pairs = 1 },
	} {
		s := reliabilityStudy()
		change(&s)
		if _, err := CompareReliability(t.Context(), s); err == nil {
			t.Fatal("accepted invalid study")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := CompareReliability(ctx, reliabilityStudy()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestReliabilityTrafficReplay(t *testing.T) {
	s := reliabilityStudy()
	s.Pairs = nil
	s.Replay = &TrafficReplay{RPSPerGPU: 10, PriceMicros: 100, StressMultiplier: 2,
		Baseline:  ScalePolicy{Initial: 1, Limit: 3, AtPercent: 100, Delay: 2},
		Candidate: ScalePolicy{Initial: 1, Limit: 3, AtPercent: 80, Delay: 1},
		Traces:    []TrafficTrace{{Stratum: "peak", RPS: []int64{8, 20, 20, 10}}}}
	r, err := CompareReliability(t.Context(), s)
	if err != nil || !r.Simulated || r.Decision != "hold" || !slices.Contains(r.Overall.Blockers, "simulation_only") || r.Overall.Pairs != 2 {
		t.Fatal(r, err)
	}
	base, cand := r.Groups[1].Baseline, r.Groups[1].Candidate
	if base.Requests != 58 || base.Good != 38 || *base.GPUCostMicros != 700 || *base.ImpactMinutes != 2.0/60 || cand.Good != 58 || cand.Review != nil || *cand.WorstReadySeconds != 1 || r.Groups[3].Candidate.Requests != 116 {
		t.Fatal(r)
	}
	s.Replay.Traces[0].RPS = []int64{1, 11}
	r, err = CompareReliability(t.Context(), s)
	if err != nil || r.Overall.Baseline.WorstReadySeconds != nil {
		t.Fatal(r, err)
	}
	s.Replay.Traces[0].RPS = []int64{1, -1}
	if _, err := CompareReliability(t.Context(), s); err == nil {
		t.Fatal("negative arrival rate")
	}
}

func TestReliabilityMeasuredStudyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "study.json")
	s := reliabilityStudy()
	write := func() {
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write()
	r, err := RunReliabilityStudy(t.Context(), path)
	if err != nil || r.Decision != "review" || r.Simulated {
		t.Fatal(r, err)
	}
	for i := range s.Pairs {
		*s.Pairs[i].Candidate.ImpactSeconds = 120
		s.Pairs[i].Candidate.Review.Repeats = 1
	}
	write()
	r, err = RunReliabilityStudy(t.Context(), path)
	if err != nil || r.Decision != "hold" || !slices.Contains(r.Overall.Blockers, "no_measured_benefit") {
		t.Fatal(r, err)
	}
}

func TestReliabilityTraceGap(t *testing.T) {
	var trace TrafficTrace
	if err := json.Unmarshal([]byte(`{"stratum":"peak","rps":[30,null,40]}`), &trace); err == nil {
		t.Fatal("missing second treated as zero load")
	}
}

func TestReliabilityHoldout(t *testing.T) {
	s := reliabilityStudy()
	for _, tc := range []struct {
		hashes []string
		reason string
	}{
		{nil, "tuning_set_unknown"},
		{[]string{s.Pairs[0].Baseline.TrafficHash}, "tuning_overlap"},
		{[]string{cpkit.HashBytes([]byte("training"))}, ""},
	} {
		s.TuningTrafficHashes = tc.hashes
		r, err := CompareReliability(t.Context(), s)
		if err != nil || (tc.reason == "" && r.Decision != "review") || (tc.reason != "" && (r.Decision != "hold" || !slices.Contains(r.Overall.Blockers, tc.reason))) {
			t.Errorf("%s: %s %v %v", tc.reason, r.Decision, r.Overall.Blockers, err)
		}
	}
	for _, bad := range [][]string{{"invalid"}, {"", ""}, {s.Pairs[0].Baseline.TrafficHash, s.Pairs[0].Baseline.TrafficHash}} {
		s.TuningTrafficHashes = bad
		if _, err := CompareReliability(t.Context(), s); err == nil {
			t.Error("invalid tuning manifest accepted")
		}
	}
}

func TestMeasuredServiceStudyWithoutGPU(t *testing.T) {
	s := reliabilityStudy()
	s.Service = "service://prod/checkout"
	for i := range s.Pairs {
		p := &s.Pairs[i]
		for _, run := range []*PolicyRun{&p.Baseline, &p.Candidate} {
			run.ServiceCostMicros = run.GPUCostMicros
			run.GPUCostMicros, run.GPUSeconds = nil, nil
		}
	}
	path := filepath.Join(t.TempDir(), "checkout.json")
	write := func() {
		t.Helper()
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write()
	r, err := RunReliabilityStudy(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	metrics := r.Overall.Baseline
	if r.Decision != "review" || r.Overall.Delta.GPUMinutes != nil || metrics.GPUCostMicros != nil || metrics.USDPerGood == nil || *metrics.USDPerGood != .01 || metrics.ServiceCostMicros == nil || *metrics.ServiceCostMicros != 7600000 {
		t.Fatalf("wrong service metrics %+v", r.Overall)
	}
	candidate := &s.Pairs[0].Candidate
	*candidate.ServiceCostMicros += 1000
	r, err = CompareReliability(t.Context(), s)
	if err != nil || r.Decision != "hold" || !slices.Contains(r.Overall.Blockers, "usd_per_good_request") {
		t.Fatalf("cost increase not blocked: %s %v", r.Decision, err)
	}
	candidate.ServiceCostMicros = nil
	r, err = CompareReliability(t.Context(), s)
	if err != nil || r.Decision != "hold" || !slices.Contains(r.Overall.Blockers, "missing_metrics") {
		t.Fatalf("missing cost not blocked: %s %v", r.Decision, err)
	}
	candidate.GPUSeconds = new(int64(120))
	candidate.GPUCostMicros = new(int64(950000))
	if _, err := CompareReliability(t.Context(), s); err == nil {
		t.Fatal("compared different cost bases")
	}
}
