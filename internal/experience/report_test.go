package experience

import (
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/work"
)

func TestReportUsesIndependentDenominators(t *testing.T) {
	empty := Summarize(nil)
	if empty.RCA.Value != nil || empty.Savings.Value != nil || empty.MTTR.Value != nil {
		t.Fatal("no data presented as zero")
	}
	yes := true
	secs := 9.0
	s := Sample{WorkID: "1", Template: "serving", Subjects: []string{"service://x/y"}, Status: work.StatusSucceeded, RecoverySeconds: &secs, Prediction: "key", CostMicros: 800000, Actions: []Change{{ID: "a", Name: "scale", Target: "pool", Version: "v1", Applied: true, State: action.StateVerified}}}
	s.Review = &Review{Truth: "key", Autonomous: &yes, Unsafe: []string{}, GPU: &GPUCost{BaselineMicros: 1200000, ActualMicros: 1700000, WindowSeconds: 60}}
	r := Summarize([]Sample{s, {WorkID: "2", Status: work.StatusFailed}})
	if *r.RCA.Value != 1 || *r.Verified.Value != 0.5 || *r.Automatic.Value != 1 || *r.Cost.Value != 0.4 || *r.Savings.Value != -0.5 || *r.MTTR.Value != 9 || *r.Unsafe.Value != 0 {
		t.Fatalf("%+v", r)
	}
	s.Review.Evidence = "proof"
	s.Review.Truth = evidence.HypothesisKey("cause")
	if err := s.Validate(*s.Review); err != nil {
		t.Fatal(err)
	}
	s.Actions[0].Approval = true
	if s.Validate(*s.Review) == nil {
		t.Fatal("approved resolution marked autonomous")
	}
}

func TestRecommendationsRequireRepeatedSafeOutcomes(t *testing.T) {
	var data []Sample
	for _, id := range []string{"a", "b", "c"} {
		secs := 20.0
		data = append(data, Sample{WorkID: id, Status: work.StatusSucceeded, Template: "serving", Subjects: []string{"service://x/y"}, RecoverySeconds: &secs, Actions: []Change{{ID: id, Name: "scale", Target: "pool", Version: "v1", Applied: true, State: action.StateVerified}}, Review: &Review{Unsafe: []string{}}})
	}
	if len(Summarize(data[:2]).Recommendations) > 0 || len(Summarize(data).Recommendations) != 1 {
		t.Fatal("bad support threshold")
	}
	data[0].Secondary = 1
	if len(Summarize(data).Recommendations) > 0 {
		t.Fatal("ignored secondary incident")
	}
	data[0].Secondary = 0
	pending := Sample{WorkID: "pending", Template: "serving", Subjects: data[0].Subjects, Status: work.StatusFailed, Unresolved: true, Actions: []Change{{Name: "scale", Target: "pool", Version: "v1"}}}
	if len(Summarize(append(data, pending)).Recommendations) > 0 {
		t.Fatal("ignored pending effect")
	}
	data[0].Actions[0].Version = "v2"
	if len(Summarize(data).Recommendations) > 0 {
		t.Fatal("mixed versions")
	}
}

func TestRecoveryRequiresCurrentMachineOutcome(t *testing.T) {
	w := work.Work{ID: "w", TenantID: "t", Status: work.StatusSucceeded, Generation: 1, CreatedAt: time.Now()}
	if recovery(w, nil) != nil {
		t.Fatal("unverified success")
	}
}

func TestEffectsRequireDisjointWindows(t *testing.T) {
	at := time.Unix(100, 0)
	m := func(start, end int64, value float64) Measurement {
		f, l := time.Unix(start, 0), time.Unix(end, 0)
		return Measurement{WorkID: "incident", ID: "ttft", At: l, From: &f, Through: &l, Value: value}
	}
	s := Sample{WorkID: "incident", Actions: []Change{{ID: "a", Dispatched: &at, Applied: true}}, Measurements: []Measurement{m(70, 80, 3), m(85, 95, 2), m(95, 101, 10), m(101, 115, 1), m(116, 129, 0)}}
	if p := s.effects(); len(p) != 1 || p[0].Delta != -1 || p[0].Before.Value != 2 {
		t.Fatal(p)
	}
	s.Actions = append(s.Actions, s.Actions[0])
	if len(s.effects()) != 0 {
		t.Fatal("attribution across concurrent actions")
	}
	s.Actions = s.Actions[:1]
	s.Measurements = s.Measurements[:3]
	if len(s.effects()) != 0 {
		t.Fatal("overlapping measurements")
	}
}
