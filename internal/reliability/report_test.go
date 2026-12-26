package reliability

import (
	"math"
	"slices"
	"testing"
	"time"

	"go-sre-harness/internal/impact"
)

func hour(at time.Time) Window {
	return Window{Service: "service://prod/inference", Start: at, Source: "gateway-v2", TargetPPM: 990000,
		Measurement: Measurement{Traffic: Traffic{Requests: 100, Good: 98}, ImpactSeconds: new(int64(60)), GPUSeconds: new(int64(600)), GPUCostMicros: new(int64(1000)),
			Review: &Review{Alerts: 3, Reviewed: 3, FalsePositives: 1, DuplicateAlerts: 2, Incidents: 2, Interventions: 1, Repeats: 1}},
		Capacity: &Capacity{PeakRPS: 150, ForecastRPS: 180, ReadyRPS: 200, RollbackRPS: 30},
		Toil:     []Task{{Operation: "restart", Count: 1, Seconds: 120}}}
}

func TestReliabilitySummary(t *testing.T) {
	end := time.Date(2026, 10, 8, 10, 0, 0, 0, time.UTC)
	a, b := hour(end.Add(-2*time.Hour)), hour(end.Add(-time.Hour))
	b.Traffic = Traffic{Requests: 900, Good: 900}
	b.Review = &Review{Alerts: 1, Reviewed: 1}
	b.Releases = []Release{{ChangeID: "v2", Canary: &ReleaseTraffic{Requests: 20, Good: 19}, Control: &ReleaseTraffic{Requests: 20, Good: 20}}}
	period := Period{Service: a.Service, From: a.Start, Until: end}
	r, err := Summarize(period, []Window{a, b}, []impact.Change{{ID: "v2", Category: impact.CategoryRelease, StartedAt: b.Start, AffectedSubjects: []string{a.Service}}})
	if err != nil {
		t.Fatal(err)
	}
	m := r.Metrics
	if r.Hours != 2 || m.Requests != 1000 || m.Good != 998 || *m.GoodRate != .998 || *m.ImpactMinutes != 2 || *m.GPUMinutes != 20 || math.Abs(*m.USDPerGood-.002/998) > 1e-12 || *m.FalsePositiveRate != .25 || *m.InterventionRate != .5 || m.Review.Repeats != 1 || m.Review.DuplicateAlerts != 2 {
		t.Fatalf("%+v", r)
	}
	if *r.Budget.Burn != .2 || *r.Budget.Remaining != 8 || *r.LastHour.Burn != 0 || r.HeadroomRPS == nil || *r.HeadroomRPS != -10 || r.ToilSeconds != 240 || r.RepeatedTasks != 1 || len(r.Releases) != 1 || !slices.Contains(r.Risks, "canary_regression") || !slices.Contains(r.Risks, "capacity_shortfall") {
		t.Fatal(r)
	}
}

func TestReliabilityUnknowns(t *testing.T) {
	end := time.Date(2026, 10, 8, 10, 0, 0, 0, time.UTC)
	a := hour(end.Add(-2 * time.Hour))
	p := Period{a.Service, a.Start, end}
	a.Measurement = Measurement{}
	a.Toil = nil
	r, err := Summarize(p, []Window{a}, nil)
	if err != nil || r.Metrics.USDPerGood != nil || r.Metrics.FalsePositiveRate != nil || r.Metrics.ImpactMinutes != nil || r.Budget.Burn != nil || r.HeadroomRPS != nil || !slices.Contains(r.Risks, "missing_hours") || !slices.Contains(r.Risks, "no_traffic") || r.ToilHours != 0 {
		t.Fatal(r, err)
	}
	for _, bad := range []func(*Window){
		func(w *Window) { w.Start = end },
		func(w *Window) { w.Start = w.Start.Add(time.Second) },
		func(w *Window) { w.Service = "service://../prod" },
		func(w *Window) { w.Good = 101 },
		func(w *Window) { w.GPUCostMicros = new(int64(-1)) },
		func(w *Window) { w.Review.Repeats = 3 },
		func(w *Window) { w.Review.Reviewed = 0 },
		func(w *Window) { w.Toil = append(w.Toil, w.Toil[0]) },
		func(w *Window) { w.Releases = []Release{{ChangeID: "v1", Control: &ReleaseTraffic{}}} },
	} {
		w := hour(a.Start)
		bad(&w)
		if w.Validate(end) == nil {
			t.Errorf("accepted %+v", w)
		}
	}
	if _, err = Summarize(p, []Window{a, a}, nil); err == nil {
		t.Fatal("duplicate hour")
	}
	b := hour(end.Add(-time.Hour))
	b.TargetPPM = 999000
	r, err = Summarize(p, []Window{a, b}, nil)
	if err != nil || r.Budget.Burn != nil || !slices.Contains(r.Risks, "target_changed") || r.Metrics.USDPerGood != nil {
		t.Fatal(r, err)
	}
}

func TestReliabilityBurnAndReleaseRisk(t *testing.T) {
	end := time.Date(2026, 10, 8, 10, 0, 0, 0, time.UTC)
	a, b := hour(end.Add(-2*time.Hour)), hour(end.Add(-time.Hour))
	a.TargetPPM, b.TargetPPM = 1e6, 1e6
	a.Releases = []Release{{ChangeID: "r1", Canary: &ReleaseTraffic{Requests: 100, Good: 90}, Control: &ReleaseTraffic{Requests: 100, Good: 100}}}
	b.Releases = []Release{{ChangeID: "r1", Canary: &ReleaseTraffic{Requests: 100, Good: 100}, Control: &ReleaseTraffic{Requests: 100, Good: 90}}, {ChangeID: "r2", PlannedAt: &end}}
	r, err := Summarize(Period{a.Service, a.Start, end}, []Window{a, b}, nil)
	if err != nil || !slices.Contains(r.Risks, "canary_regression") || slices.Contains(r.Risks, "canary_unknown") || *r.Releases[0].GoodRateDelta != 0 || r.Budget.Burn != nil || *r.Budget.Remaining != -4 || !slices.Contains(r.Risks, "budget_exhausted") || !slices.Contains(r.Risks, "recent_burn") {
		t.Fatal(r, err)
	}
}

func TestReleaseRiskPreservesHourlyEvidence(t *testing.T) {
	end := time.Date(2026, 10, 8, 10, 0, 0, 0, time.UTC)
	a, b, c := hour(end.Add(-3*time.Hour)), hour(end.Add(-2*time.Hour)), hour(end.Add(-time.Hour))
	pair := func(canary, control ReleaseTraffic) []Release {
		return []Release{{ChangeID: "v1", Canary: &canary, Control: &control}}
	}
	a.Releases = pair(ReleaseTraffic{100, 90}, ReleaseTraffic{100, 100})
	b.Releases = pair(ReleaseTraffic{100, 100}, ReleaseTraffic{100, 90})
	c.Releases = pair(ReleaseTraffic{100, 0}, ReleaseTraffic{})
	r, err := Summarize(Period{a.Service, a.Start, end}, []Window{a, b, c}, nil)
	if err != nil || len(r.Releases) != 1 {
		t.Fatal(r, err)
	}
	v := r.Releases[0]
	if v.GoodRateDelta == nil || *v.GoodRateDelta != 0 || !slices.Equal(v.RegressedHours, []time.Time{a.Start}) || !slices.Equal(v.UnpairedHours, []time.Time{c.Start}) || !slices.Contains(r.Risks, "canary_unknown") || !slices.Contains(r.Risks, "canary_regression") {
		t.Fatal(v, r.Risks)
	}
	r, err = Summarize(Period{a.Service, a.Start, end}, []Window{a}, nil)
	if err != nil || !slices.Contains(r.Risks, "release_schedule_unknown") {
		t.Fatal(r.Risks, err)
	}
}

func TestServiceCostCoverage(t *testing.T) {
	start := time.Date(2026, 10, 8, 10, 0, 0, 0, time.UTC)
	a, b := hour(start), hour(start.Add(time.Hour))
	for _, w := range []*Window{&a, &b} {
		w.Service = "service://prod/cart"
		w.GPUSeconds, w.GPUCostMicros = nil, nil
		w.ServiceCostMicros = new(int64(1000))
	}
	period := Period{Service: a.Service, From: start, Until: start.Add(2 * time.Hour)}
	check := func(w Window, complete bool) {
		t.Helper()
		r, err := Summarize(period, []Window{a, w}, nil)
		if err != nil {
			t.Fatal(err)
		}
		m := r.Metrics
		if slices.Contains(r.Risks, "cost_unknown") == complete || (m.USDPerGood != nil) != complete || m.GPUMinutes != nil || m.GPUCostMicros != nil || (m.ServiceCostMicros != nil) != complete {
			t.Errorf("complete=%t risks=%v metrics=%+v", complete, r.Risks, m)
		}
	}
	check(b, true)
	b.ServiceCostMicros = nil
	check(b, false)
	b.GPUSeconds, b.GPUCostMicros = new(int64(20)), new(int64(300))
	check(b, false)
	b.ServiceCostMicros = new(int64(200))
	if err := b.Measurement.Validate(3600); err == nil {
		t.Error("mixed service and GPU measurement accepted")
	}
}
