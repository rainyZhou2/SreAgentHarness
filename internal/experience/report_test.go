package experience

import (
	"context"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/outcome"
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

func TestRecoveryRespectsFinalTemplateSpecAndHumanBoundary(t *testing.T) {
	at := time.Now().UTC()
	spec := outcome.Spec{Version: 1, AllOf: []outcome.Objective{{ID: "ready", Kind: outcome.KindState, State: &outcome.StateExpr{Predicate: "ready", Equals: "yes"}}}}
	w := work.Work{ID: "w", TenantID: "t", Generation: 1, Status: work.StatusSucceeded, CreatedAt: at.Add(-time.Hour), Template: work.Template{Stages: []work.Stage{{Type: work.StageVerify, Verify: &work.VerifySpec{Spec: &spec}}}}}
	ev := outcome.Evaluation{TenantID: "t", WorkID: "w", Generation: 1, SpecHash: spec.Hash(), Verdict: outcome.Satisfied, RawVerdict: outcome.Satisfied, EvaluatedAt: at, Objectives: []outcome.ObjectiveResult{{ID: "ready", Kind: outcome.KindState, Verdict: outcome.Satisfied}}}
	if recovery(w, w.CurrentOutcomes([]outcome.Evaluation{ev})) == nil {
		t.Fatal("final template proof missing")
	}
	spec.AllOf[0] = outcome.Objective{ID: "ack", Kind: outcome.KindHuman}
	ev.SpecHash = spec.Hash()
	ev.Objectives[0] = outcome.ObjectiveResult{ID: "ack", Kind: outcome.KindHuman, Verdict: outcome.Satisfied}
	if recovery(w, w.CurrentOutcomes([]outcome.Evaluation{ev})) != nil {
		t.Fatal("human confirmation is not recovery")
	}
}

type recoveryHistory struct {
	Ledger
	history []outcome.Evaluation
}

func (l recoveryHistory) ListOutcomes(context.Context, string, string, int) ([]outcome.Evaluation, error) {
	return l.history, nil
}
func (recoveryHistory) ListActions(context.Context, string, string) ([]action.Record, error) {
	return nil, nil
}
func (recoveryHistory) ListHypotheses(context.Context, string, string) ([]evidence.Hypothesis, error) {
	return nil, nil
}
func (recoveryHistory) ListEvidence(context.Context, string, string, int) ([]evidence.Record, error) {
	return nil, nil
}

func TestRecoveryTimingRestartsAfterRebound(t *testing.T) {
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	spec := outcome.Spec{Version: 1, AllOf: []outcome.Objective{{ID: "ready", Kind: outcome.KindState, State: &outcome.StateExpr{Predicate: "ready", Equals: "yes"}}}}
	w := work.Work{ID: "w", TenantID: "t", Generation: 1, CreatedAt: start, Goal: work.GoalSpec{Success: &spec}}
	result := func(minute int, verdict outcome.Verdict) outcome.Evaluation {
		return outcome.Evaluation{WorkID: w.ID, TenantID: w.TenantID, Generation: w.Generation, EvaluatedAt: start.Add(time.Duration(minute) * time.Minute),
			SpecHash: spec.Hash(), RawVerdict: verdict, Verdict: verdict, Objectives: []outcome.ObjectiveResult{{ID: "ready", Kind: outcome.KindState, Verdict: verdict}}}
	}
	for _, gap := range []outcome.Verdict{outcome.NotSatisfied, outcome.Inconclusive} {
		history := []outcome.Evaluation{result(5, outcome.Satisfied), result(4, outcome.Satisfied), result(3, gap), result(2, outcome.Satisfied)}
		for _, offset := range []int{0, 2} {
			var meta attributionMeta
			source := Source{Ledger: recoveryHistory{history: history[offset:]}}
			d := Detail{Sample: Sample{WorkID: w.ID}}
			if err := source.collect(context.Background(), &d, w, start.Add(6*time.Minute), &meta); err != nil {
				t.Fatal(err)
			}
			if offset == 0 && (meta.rawSatisfiedAt == nil || !meta.rawSatisfiedAt.Equal(history[1].EvaluatedAt)) || offset == 2 && meta.rawSatisfiedAt != nil {
				t.Errorf("gap=%s offset=%d raw recovery=%v", gap, offset, meta.rawSatisfiedAt)
			}
		}
	}
}

type reopenedLedger struct {
	recoveryHistory
	child work.Work
}

func (l reopenedLedger) WorkGraph(context.Context, string, string) (work.Graph, error) {
	return work.Graph{RootID: l.child.RootID, Nodes: []work.GraphNode{{ID: l.child.ID}}}, nil
}
func (l reopenedLedger) GetWork(context.Context, string, string) (work.Work, error) {
	return l.child, nil
}
func (reopenedLedger) SecondaryIncidentsFor(context.Context, string, string) ([]work.SecondaryIncident, error) {
	return nil, nil
}
func (reopenedLedger) IncidentReview(context.Context, string, string) (*Assessment, error) {
	return nil, nil
}
func (l reopenedLedger) ListHypotheses(_ context.Context, _, id string) ([]evidence.Hypothesis, error) {
	if id != l.child.ID {
		return nil, nil
	}
	return []evidence.Hypothesis{{Category: evidence.CatRootCause, Statement: "old hypothesis"}}, nil
}
func (l reopenedLedger) ListActions(_ context.Context, _, id string) ([]action.Record, error) {
	if id != l.child.ID {
		return nil, nil
	}
	return []action.Record{{State: action.StateEffectUnknown}}, nil
}
func TestReopenRetainsPriorRisksWithoutReusingOldHypotheses(t *testing.T) {
	w := work.Work{TenantID: "t", ID: "root", Kind: work.KindIncident, Generation: 2}
	ledger := reopenedLedger{child: work.Work{TenantID: w.TenantID, ID: "rca", ParentID: w.ID, RootID: w.ID, Status: work.StatusSucceeded, Goal: work.GoalSpec{Labels: map[string]string{"parent_generation": "1"}}}}
	src := Source{Ledger: ledger}
	for generation, want := range map[int]int{2: 0, 1: 1} {
		w.Generation = generation
		s, err := src.Read(context.Background(), w, time.Now().UTC(), false)
		if err != nil || !s.Unresolved || len(s.Hypotheses) != want {
			t.Fatalf("generation=%d hypotheses=%v unresolved=%t err=%v", generation, s.Hypotheses, s.Unresolved, err)
		}
	}
}

func (recoveryHistory) IncidentDuty(context.Context, string, string) (*duty.State, error) {
	return nil, nil
}
