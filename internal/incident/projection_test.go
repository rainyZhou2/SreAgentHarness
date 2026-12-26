package incident

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/evidenceplan"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

var (
	testNow = time.Date(2026, 11, 14, 12, 0, 0, 0, time.UTC)
	testAt  = testNow.Add(-time.Hour)
)

type fakeStore struct {
	children     []work.Work
	actions      []action.Record
	outcomes     map[string][]outcome.Evaluation
	hypotheses   map[string][]evidence.Hypothesis
	ledger       map[string][]evidence.Record
	postmortems  []work.Work
	subjects     map[string][]work.SubjectLink
	secondary    []work.SecondaryIncident
	err          error
	subjectsErr  error
	secondaryErr error
}

func (f *fakeStore) Children(context.Context, string, string) ([]work.Work, error) {
	return f.children, f.err
}
func (f *fakeStore) ListOutcomes(_ context.Context, _, id string, _ int) ([]outcome.Evaluation, error) {
	return f.outcomes[id], f.err
}
func (f *fakeStore) ListHypotheses(_ context.Context, _, id string) ([]evidence.Hypothesis, error) {
	return f.hypotheses[id], f.err
}
func (f *fakeStore) ListEvidence(_ context.Context, _, id string, _ int) ([]evidence.Record, error) {
	return f.ledger[id], f.err
}
func (f *fakeStore) PostmortemsFor(context.Context, string, string) ([]work.Work, error) {
	return f.postmortems, f.err
}
func (f *fakeStore) ListSubjects(_ context.Context, _, id string) ([]work.SubjectLink, error) {
	return f.subjects[id], f.subjectsErr
}
func (f *fakeStore) SecondaryIncidentsFor(context.Context, string, string) ([]work.SecondaryIncident, error) {
	return f.secondary, f.secondaryErr
}

func incidentWork() work.Work {
	spec := outcome.Spec{AllOf: []outcome.Objective{{ID: "healthy", Kind: outcome.KindState,
		State: &outcome.StateExpr{Predicate: "ready", Equals: "yes"}}}}
	if err := spec.Normalize(); err != nil {
		panic(err)
	}
	return work.Work{ID: "inc", TenantID: "tenant", Kind: work.KindIncident, Status: work.StatusActive,
		Generation: 2, Goal: work.GoalSpec{Success: &spec}}
}

func childWork(id, role string, status work.Status) work.Work {
	w := incidentWork()
	w.ID, w.ParentID, w.Status = id, "inc", status
	w.Goal.Labels = map[string]string{"child_key": role, "parent_generation": strconv.Itoa(w.Generation)}
	return w
}

func evaluation(w work.Work, verdict, raw outcome.Verdict) outcome.Evaluation {
	return outcome.Evaluation{ID: "eval-" + string(verdict), TenantID: w.TenantID, WorkID: w.ID,
		Generation: w.Generation, SpecHash: w.Goal.Success.Hash(), Verdict: verdict, RawVerdict: raw, EvaluatedAt: testNow,
		Objectives: []outcome.ObjectiveResult{{ID: "healthy", Kind: outcome.KindState, Verdict: raw}}}
}

func projectForTest(t *testing.T, w work.Work, store *fakeStore) Projection {
	t.Helper()
	got, err := Project(context.Background(), store, w, testNow)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestRecoveryUsesOnlyCurrentMachineOutcome(t *testing.T) {
	for _, tc := range []struct {
		name     string
		children []work.Work
		outcome  *outcome.Evaluation
		want     RecoveryStatus
	}{
		{name: "impact active", want: RecoveryImpactActive},
		{name: "mitigating", children: []work.Work{childWork("mit", "mitigation", work.StatusActive)}, want: RecoveryMitigating},
		{name: "stabilizing", want: RecoveryStabilizing},
		{name: "recovered", want: RecoveryRecovered},
		{name: "impact stopped by mitigation", children: []work.Work{childWork("mit", "mitigation", work.StatusSucceeded)}, want: RecoveryImpactStopped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := incidentWork()
			store := &fakeStore{children: tc.children, outcomes: map[string][]outcome.Evaluation{}}
			switch tc.want {
			case RecoveryStabilizing:
				ev := evaluation(w, outcome.Inconclusive, outcome.Satisfied)
				store.outcomes[w.ID] = []outcome.Evaluation{ev}
			case RecoveryRecovered:
				ev := evaluation(w, outcome.Satisfied, outcome.Satisfied)
				store.outcomes[w.ID] = []outcome.Evaluation{ev}
			case RecoveryImpactStopped:
				ev := evaluation(tc.children[0], outcome.Satisfied, outcome.Satisfied)
				store.outcomes[tc.children[0].ID] = []outcome.Evaluation{ev}
			}
			got := projectForTest(t, w, store)
			if got.Recovery.Status != tc.want {
				t.Fatalf("recovery=%s want %s", got.Recovery.Status, tc.want)
			}
		})
	}
}

func TestRecoveryReboundAndStaleEvidence(t *testing.T) {
	w := incidentWork()
	current := evaluation(w, outcome.Satisfied, outcome.Satisfied)
	rebound := evaluation(w, outcome.NotSatisfied, outcome.NotSatisfied)
	store := &fakeStore{outcomes: map[string][]outcome.Evaluation{w.ID: {rebound, current}}}
	if got := projectForTest(t, w, store); got.Recovery.Status != RecoveryImpactActive {
		t.Fatalf("old success hid rebound: %+v", got.Recovery)
	}

	stale := current
	stale.Generation--
	store.outcomes[w.ID] = []outcome.Evaluation{stale}
	if got := projectForTest(t, w, store); got.Recovery.Status != RecoveryImpactActive || got.Recovery.Outcome != nil {
		t.Fatalf("old generation used: %+v", got.Recovery)
	}
	stale = current
	stale.SpecHash = "old-spec"
	store.outcomes[w.ID] = []outcome.Evaluation{stale}
	if got := projectForTest(t, w, store); got.Recovery.Status != RecoveryImpactActive {
		t.Fatalf("old success spec used: %+v", got.Recovery)
	}
}

func adjudicatedHypothesis(t *testing.T, w work.Work, statement, relation string, refuted bool) (evidence.Hypothesis, []evidence.Record) {
	t.Helper()
	scope := evidence.DecisionScope{TenantID: w.TenantID, WorkID: w.ID, Generation: w.Generation}
	ledger := []evidence.Record{{ID: "support", TenantID: w.TenantID, WorkID: w.ID, SourceRef: "obs://support",
		ContentHash: "support", CapturedAt: testAt, TrustTier: "T2", Quality: evidence.QualityValid, Relation: relation}}
	h := evidence.ResultHypothesis{Statement: statement, Category: evidence.CatRootCause, Status: "VERIFIED", Supports: []string{"evidence:support"}}
	if refuted {
		ledger = append(ledger, evidence.Record{ID: "refute", TenantID: w.TenantID, WorkID: w.ID, SourceRef: "obs://refute",
			ContentHash: "refute", CapturedAt: testAt, TrustTier: "T2", Quality: evidence.QualityValid, Relation: evidence.RelRefutes})
		h.Refutes = []string{"evidence:refute"}
	}
	_, hs, err := evidence.Adjudicate(scope, []evidence.ResultEnvelope{{RunID: "run", Status: "COMPLETED", Hypotheses: []evidence.ResultHypothesis{h}}}, ledger, testAt)
	if err != nil || len(hs) != 1 {
		t.Fatalf("adjudicate: %+v %v", hs, err)
	}
	return hs[0], ledger
}

func TestRCAAggregatesCurrentRootCauseDecisions(t *testing.T) {
	rca := childWork("rca", "rca", work.StatusActive)
	confirmed, ledger := adjudicatedHypothesis(t, rca, "bad deploy", evidence.RelCausedBy, false)
	probable, probableLedger := adjudicatedHypothesis(t, rca, "bad deploy", evidence.RelSupports, false)
	contested, contestedLedger := adjudicatedHypothesis(t, rca, "bad deploy", evidence.RelCausedBy, true)

	for _, tc := range []struct {
		name       string
		children   []work.Work
		hypothesis *evidence.Hypothesis
		ledger     []evidence.Record
		want       RCAStatus
		known      bool
	}{
		{name: "not started", want: RCANotStarted},
		{name: "investigating", children: []work.Work{rca}, want: RCAInvestigating},
		{name: "confirmed", children: []work.Work{rca}, hypothesis: &confirmed, ledger: ledger, want: RCAConfirmed, known: true},
		{name: "probable", children: []work.Work{rca}, hypothesis: &probable, ledger: probableLedger, want: RCAProbable},
		{name: "contested", children: []work.Work{rca}, hypothesis: &contested, ledger: contestedLedger, want: RCAContested},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStore{children: tc.children, hypotheses: map[string][]evidence.Hypothesis{}, ledger: map[string][]evidence.Record{}}
			if tc.hypothesis != nil {
				store.hypotheses[rca.ID] = []evidence.Hypothesis{*tc.hypothesis}
				store.ledger[rca.ID] = tc.ledger
			}
			got := projectForTest(t, incidentWork(), store)
			if got.RCA.Status != tc.want || got.RCA.RootCauseKnown != tc.known {
				t.Fatalf("RCA=%+v want %s known=%v", got.RCA, tc.want, tc.known)
			}
		})
	}
}

func TestRCAConfirmedIgnoresOpenAlternativesButNotCompetingCause(t *testing.T) {
	rca := childWork("rca", "rca", work.StatusActive)
	confirmed, ledger := adjudicatedHypothesis(t, rca, "bad deploy", evidence.RelCausedBy, false)
	open := evidence.Hypothesis{TenantID: rca.TenantID, WorkID: rca.ID, Key: "open", Statement: "untested capacity", Category: evidence.CatRootCause}
	store := &fakeStore{children: []work.Work{rca}, hypotheses: map[string][]evidence.Hypothesis{rca.ID: {confirmed, open}}, ledger: map[string][]evidence.Record{rca.ID: ledger}}
	got := projectForTest(t, incidentWork(), store)
	if got.RCA.Status != RCAConfirmed || got.RCA.OpenHypotheses != 1 {
		t.Fatalf("open alternative hid confirmed cause: %+v", got.RCA)
	}

	other := childWork("rca2", "rca", work.StatusSucceeded)
	second, secondLedger := adjudicatedHypothesis(t, other, "database failover", evidence.RelCausedBy, false)
	store.children = append(store.children, other)
	store.hypotheses[other.ID] = []evidence.Hypothesis{second}
	store.ledger[other.ID] = secondLedger
	got = projectForTest(t, incidentWork(), store)
	if got.RCA.Status != RCAContested {
		t.Fatalf("competing causes not contested: %+v", got.RCA)
	}
}

func TestRCARejectsDecisionInvalidatedByCurrentLedger(t *testing.T) {
	rca := childWork("rca", "rca", work.StatusActive)
	h, ledger := adjudicatedHypothesis(t, rca, "bad deploy", evidence.RelCausedBy, false)
	ledger = append(ledger, evidence.Record{ID: "new", TenantID: rca.TenantID, WorkID: rca.ID, SourceRef: "obs://new",
		ContentHash: "new", CapturedAt: testAt.Add(time.Minute), TrustTier: "T2", Quality: evidence.QualityValid, Relation: evidence.RelRefutes,
		Supersedes: "support"})
	store := &fakeStore{children: []work.Work{rca}, hypotheses: map[string][]evidence.Hypothesis{rca.ID: {h}}, ledger: map[string][]evidence.Record{rca.ID: ledger}}
	got := projectForTest(t, incidentWork(), store)
	if got.RCA.Status != RCAInconclusive || got.RCA.RootCauseKnown || len(got.RCA.Decisions) != 0 {
		t.Fatalf("obsolete decision accepted: %+v", got.RCA)
	}
}

func TestRCATerminalWithoutConclusionIsExplicitlyUnknown(t *testing.T) {
	rca := childWork("rca", "rca", work.StatusSucceeded)
	got := projectForTest(t, incidentWork(), &fakeStore{children: []work.Work{rca}})
	if got.RCA.Status != RCAInconclusive || got.RCA.RootCauseKnown {
		t.Fatalf("unknown root cause not explicit: %+v", got.RCA)
	}
}

func TestProjectPropagatesStoreFailure(t *testing.T) {
	want := errors.New("ledger unavailable")
	_, err := Project(context.Background(), &fakeStore{err: want}, incidentWork(), testNow)
	if !errors.Is(err, want) {
		t.Fatalf("error=%v", err)
	}
}

func TestProjectRejectsNonIncident(t *testing.T) {
	w := incidentWork()
	w.Kind = work.KindRoutine
	_, err := Project(context.Background(), &fakeStore{}, w, testNow)
	if !errors.Is(err, work.ErrInvalid) {
		t.Fatalf("error=%v", err)
	}
}

func TestProjectionDoesNotMutateGoal(t *testing.T) {
	w := incidentWork()
	before := cpkit.MustHash(w.Goal)
	_ = projectForTest(t, w, &fakeStore{})
	if after := cpkit.MustHash(w.Goal); after != before {
		t.Fatal("projection mutated incident goal")
	}
}

func postmortemWork(id, source string, status work.Status, stage int) work.Work {
	return work.Work{ID: id, TenantID: "tenant", Kind: work.KindRequest, Status: status, Stage: stage,
		Goal: work.GoalSpec{Labels: map[string]string{"source_work": source, "source_generation": "2"}}, Template: work.Template{ID: work.TemplatePostmortem,
			Stages: []work.Stage{{ID: "draft", Type: work.StageRun}, {ID: "review", Type: work.StageConfirm}}}}
}

func TestPostmortemRequiresHumanReviewToPublish(t *testing.T) {
	for _, tc := range []struct {
		name string
		work *work.Work
		want PostmortemStatus
	}{
		{name: "not started", want: PostmortemNotStarted},
		{name: "drafting", work: func() *work.Work { w := postmortemWork("pm", "inc", work.StatusActive, 0); return &w }(), want: PostmortemDrafting},
		{name: "review required", work: func() *work.Work { w := postmortemWork("pm", "inc", work.StatusWaiting, 1); return &w }(), want: PostmortemReviewRequired},
		{name: "published", work: func() *work.Work { w := postmortemWork("pm", "inc", work.StatusSucceeded, 2); return &w }(), want: PostmortemPublished},
		{name: "failed after draft is not published", work: func() *work.Work { w := postmortemWork("pm", "inc", work.StatusFailed, 2); return &w }(), want: PostmortemDrafting},
		{name: "success without review is not published", work: func() *work.Work { w := postmortemWork("pm", "inc", work.StatusSucceeded, 0); return &w }(), want: PostmortemDrafting},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStore{}
			if tc.work != nil {
				store.postmortems = []work.Work{*tc.work}
			}
			got := projectForTest(t, incidentWork(), store)
			if got.Postmortem.Status != tc.want {
				t.Fatalf("postmortem=%+v want %s", got.Postmortem, tc.want)
			}
		})
	}
}

func TestPostmortemUsesNewestMatchingWork(t *testing.T) {
	old := postmortemWork("old", "inc", work.StatusSucceeded, 2)
	newer := postmortemWork("new", "inc", work.StatusWaiting, 1)
	other := postmortemWork("other", "another", work.StatusSucceeded, 2)
	got := projectForTest(t, incidentWork(), &fakeStore{postmortems: []work.Work{newer, old, other}})
	if got.Postmortem.Status != PostmortemReviewRequired || got.Postmortem.WorkID != "new" || got.Postmortem.Stage != "review" {
		t.Fatalf("wrong postmortem selected: %+v", got.Postmortem)
	}
}

func TestPostmortemOverflowFailsClosed(t *testing.T) {
	items := make([]work.Work, 201)
	for i := range items {
		items[i] = postmortemWork("pm", "inc", work.StatusActive, 0)
	}
	_, err := Project(context.Background(), &fakeStore{postmortems: items}, incidentWork(), testNow)
	if err == nil {
		t.Fatal("truncated postmortem set projected as complete")
	}
}

func TestSerialIncidentUsesItsOwnAdjudication(t *testing.T) {
	w := incidentWork()
	h, ledger := adjudicatedHypothesis(t, w, "bad deploy", evidence.RelCausedBy, false)
	got := projectForTest(t, w, &fakeStore{hypotheses: map[string][]evidence.Hypothesis{w.ID: {h}}, ledger: map[string][]evidence.Record{w.ID: ledger}})
	if got.RCA.Status != RCAConfirmed || len(got.RCA.Decisions) != 1 || got.RCA.Decisions[0].WorkID != w.ID {
		t.Fatalf("serial RCA missing: %+v", got.RCA)
	}
}

func TestRecoveryRejectsHumanOrMalformedProof(t *testing.T) {
	w := incidentWork()
	ev := evaluation(w, outcome.Satisfied, outcome.Satisfied)
	broken := ev
	broken.Objectives = nil
	s := &fakeStore{outcomes: map[string][]outcome.Evaluation{w.ID: {broken, ev}}}
	if got := projectForTest(t, w, s); got.Recovery.Status == RecoveryRecovered {
		t.Error("malformed current observation revived a green result")
	}
	w.Goal.Success = &outcome.Spec{AllOf: []outcome.Objective{{ID: "ack", Kind: outcome.KindHuman}}}
	if err := w.Goal.Success.Normalize(); err != nil {
		t.Fatal(err)
	}
	ev = evaluation(w, outcome.Satisfied, outcome.Satisfied)
	ev.Objectives = []outcome.ObjectiveResult{{ID: "ack", Kind: outcome.KindHuman, Verdict: outcome.Satisfied}}
	s.outcomes[w.ID] = []outcome.Evaluation{ev}
	if got := projectForTest(t, w, s); got.Recovery.Status == RecoveryRecovered {
		t.Error("human confirmation was treated as observed recovery")
	}
}

func TestIncidentRecoveryUsesFinalVerificationAndKeepsTelemetryGap(t *testing.T) {
	w := incidentWork()
	ev := evaluation(w, outcome.Satisfied, outcome.Satisfied)
	w.Template.Stages = []work.Stage{{ID: "validate", Type: work.StageVerify, Verify: &work.VerifySpec{Spec: w.Goal.Success}}}
	w.Goal.Success = nil
	s := &fakeStore{outcomes: map[string][]outcome.Evaluation{w.ID: {ev}}}
	if got := projectForTest(t, w, s); got.Recovery.Status != RecoveryRecovered {
		t.Errorf("missing final verification: %+v", got.Recovery)
	}
	w = incidentWork()
	child := childWork("mit", "mitigation", work.StatusSucceeded)
	s.children = []work.Work{child}
	s.outcomes[child.ID] = []outcome.Evaluation{evaluation(child, outcome.Satisfied, outcome.Satisfied)}
	gap := evaluation(w, outcome.Inconclusive, outcome.Inconclusive)
	s.outcomes[w.ID] = []outcome.Evaluation{gap}
	got := projectForTest(t, w, s)
	if got.Recovery.Outcome == nil || got.Recovery.Outcome.WorkID != w.ID || got.Recovery.Outcome.Verdict != outcome.Inconclusive || got.Recovery.Status == RecoveryImpactStopped {
		t.Fatalf("child masked loss of parent telemetry: %+v", got.Recovery)
	}
}

func TestReopenedIncidentExcludesPreviousChildren(t *testing.T) {
	w := incidentWork()
	stale := childWork("mit", "mitigation", work.StatusSucceeded)
	stale.Goal.Labels["parent_generation"] = "1"
	oldRCA := childWork("rca", "rca", work.StatusSucceeded)
	delete(oldRCA.Goal.Labels, "parent_generation")
	got := projectForTest(t, w, &fakeStore{children: []work.Work{stale, oldRCA}, outcomes: map[string][]outcome.Evaluation{stale.ID: {evaluation(stale, outcome.Satisfied, outcome.Satisfied)}}})
	if len(got.Children) != 0 || got.Recovery.Outcome != nil || got.RCA.Status != RCANotStarted {
		t.Fatalf("old children leaked into current incident: %+v", got)
	}
}

func TestHandoffPrioritizesUnknownEffectsAndOverdueWork(t *testing.T) {
	w := incidentWork()
	w.Status = work.StatusSucceeded
	due := testNow.Add(-time.Hour)
	follow := work.Work{ID: "fix-1", TenantID: w.TenantID, Status: work.StatusActive, Goal: work.GoalSpec{Deadline: &due, Labels: map[string]string{"source_work": w.ID, "improvement": "true"}}}
	failed := follow
	failed.ID, failed.Status = "fix-2", work.StatusFailed
	done := follow
	done.ID, done.Status = "fix-3", work.StatusSucceeded
	act := action.Record{Plan: action.Plan{ID: "unknown", WorkID: w.ID, TenantID: w.TenantID, Generation: w.Generation - 1}, State: action.StateEffectUnknown}
	staleApproval := act
	staleApproval.ID, staleApproval.State = "old", action.StateWaitingApproval
	s := &fakeStore{actions: []action.Record{staleApproval, act}, postmortems: []work.Work{follow, done, failed}, outcomes: map[string][]outcome.Evaluation{w.ID: {evaluation(w, outcome.Satisfied, outcome.Satisfied)}}}
	got := projectForTest(t, w, s)
	h := got.Handoff
	if len(h.Checks) == 0 || h.Checks[0] != "RECONCILE_EFFECT" || len(h.Actions) != 1 || h.Actions[0].ActionID != "unknown" || len(h.FollowUps) != 2 || !h.FollowUps[0].Overdue || h.FollowUps[1].Overdue || got.Recovery.Status != RecoveryRecovered {
		t.Fatalf("incomplete or unsafe handoff: %+v", h)
	}
}

func (f *fakeStore) ListActions(context.Context, string, string) ([]action.Record, error) {
	return f.actions, f.err
}
func (f *fakeStore) ListChildActions(context.Context, string, string) ([]action.Record, error) {
	return nil, f.err
}

func TestPriorPostmortemDoesNotCloseReopenedReview(t *testing.T) {
	w := incidentWork()
	prev := postmortemWork("old", w.ID, work.StatusSucceeded, 2)
	prev.Goal.Labels["source_generation"] = "1"
	if got := projectForTest(t, w, &fakeStore{postmortems: []work.Work{prev}}); got.Postmortem.Status != PostmortemNotStarted {
		t.Fatalf("old review: %+v", got.Postmortem)
	}
}

func TestRecoveryRejectsMismatchedChildAndCorruptParentEvidence(t *testing.T) {
	w := incidentWork()
	child := childWork("mit", "mitigation", work.StatusSucceeded)
	store := &fakeStore{children: []work.Work{child}, outcomes: map[string][]outcome.Evaluation{
		child.ID: {evaluation(child, outcome.Satisfied, outcome.Satisfied)},
	}}
	corrupt := evaluation(w, outcome.Satisfied, outcome.Satisfied)
	corrupt.Objectives[0].Verdict = outcome.NotSatisfied
	store.outcomes[w.ID] = []outcome.Evaluation{corrupt, evaluation(w, outcome.Satisfied, outcome.Satisfied)}
	if got := projectForTest(t, w, store); got.Recovery.Status != RecoveryInsufficient {
		t.Errorf("broken parent observation hidden by child: %+v", got.Recovery)
	}
	delete(store.outcomes, w.ID)
	child.Goal.Success.AllOf[0].State.Predicate = "unrelated"
	store.outcomes[child.ID] = []outcome.Evaluation{evaluation(child, outcome.Satisfied, outcome.Satisfied)}
	if got := projectForTest(t, w, store); got.Recovery.Status == RecoveryImpactStopped {
		t.Errorf("different acceptance criteria counted as mitigation: %+v", got.Recovery)
	}
}

func TestInvestigationDisplaysBothSidesAndFreshness(t *testing.T) {
	root := incidentWork()
	h, ledger := adjudicatedHypothesis(t, root, "deploy", evidence.RelCausedBy, true)
	store := &fakeStore{hypotheses: map[string][]evidence.Hypothesis{root.ID: {h}}, ledger: map[string][]evidence.Record{root.ID: ledger}}
	c := projectForTest(t, root, store).RCA.Candidates[0]
	if c.Verdict != evidence.DecisionContested || len(c.Supporting) != 1 || len(c.Refuting) != 1 || !c.Supporting[0].CapturedAt.Equal(testAt) || len(c.NextChecks) == 0 {
		t.Fatalf("missing investigation detail %+v", c)
	}
	end := testAt.Add(time.Nanosecond)
	ledger[0].ExpiresAt = &end
	c = projectForTest(t, root, store).RCA.Candidates[0]
	if c.Verdict != "" || c.Supporting[0].State != "expired" || len(c.Gaps) == 0 || len(c.NextChecks) == 0 {
		t.Fatalf("stale investigation %+v", c)
	}
}

func TestRemediationCountsCurrentGenerationOnly(t *testing.T) {
	root := incidentWork()
	root.Generation = 2
	var related []work.Work
	due := testNow.Add(-time.Hour)
	for i, status := range []work.Status{work.StatusSucceeded, work.StatusActive, work.StatusCancelled, work.StatusFailed, work.StatusSucceeded} {
		gen := "2"
		if i == 4 {
			gen = "1"
		}
		related = append(related, work.Work{ID: strconv.Itoa(i), TenantID: root.TenantID, Status: status, Goal: work.GoalSpec{Deadline: &due, Labels: map[string]string{"source_work": root.ID, "improvement": "true", "source_generation": gen}}})
	}
	got := projectForTest(t, root, &fakeStore{postmortems: related})
	m := got.Remediation
	if m.Total != 4 || m.Accepted != 1 || m.Cancelled != 1 || m.Failed != 1 || m.Overdue != 1 || m.Unassigned != 1 || m.Complete() {
		t.Fatalf("counts %+v", m)
	}
}
func (*fakeStore) LatestEvidencePlan(context.Context, string, string) (*evidenceplan.RecordedPlan, error) {
	return nil, nil
}
