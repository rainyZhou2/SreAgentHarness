package workengine

import (
	"context"
	"testing"
	"time"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/evidence"
)

type citationStore struct {
	api.Store
	run   domain.Run
	steps []domain.Step
}

func (s citationStore) GetRun(context.Context, string, string) (domain.Run, error) { return s.run, nil }
func (s citationStore) ListSteps(context.Context, string, string) ([]domain.Step, error) {
	return s.steps, nil
}

func TestRunStateResolvesCommittedObservations(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC()
	arts := artifact.NewMemory()
	put := func(kind, raw string) (*string, *string) {
		ref, hash, err := arts.Put(ctx, "tenant", kind, []byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		return &ref, &hash
	}
	result, _ := put("result", `{"hypotheses":[{"statement":"database pressure","supports":["obs:step2","obs:step2","obs:step4.1","obs:step4.2","obs:step4.3","obs:step4.4","obs:step6","obs:step8","run:other#obs:step9"]}]}`)
	s := citationStore{run: domain.Run{ID: "run", TenantID: "tenant", Status: domain.RunCompleted, ResultRef: result, WorkOwner: &domain.WorkRunOwner{WorkID: "work", Generation: 1, StageID: "investigate"}}}
	add := func(seq int64, raw string) {
		ref, hash := put("observation", raw)
		s.steps = append(s.steps, domain.Step{TenantID: "tenant", RunID: "run", Seq: seq, Kind: domain.StepTool, Status: domain.StepSucceeded, OutputRef: ref, OutputHash: hash, UpdatedAt: now})
	}
	add(2, `{"step_seq":2,"outcome":"ok","tool":"metrics","trust":"T2","content":{"private":"not for the summary"}}`)
	add(4, `{"observations":[{"step_seq":4,"part":1,"outcome":"ok","tool":"metrics","trust":"T2","content":{"private":"not for the summary"}},{"step_seq":4,"part":2,"outcome":"error","tool":"trace","trust":"T2"},{"step_seq":4,"part":3,"tool":"log","outcome":"ok","trust":"T2","content":{},"injection_suspected":["unsafe"]},{"step_seq":4,"part":4,"outcome":"ok","tool":"log","trust":"T4","content":{}}]}`)
	add(6, `{"step_seq":6,"outcome":"ok","tool":"metrics","trust":"T2","content":{}}`)
	s.steps[2].OutputHash = s.steps[0].OutputHash
	add(8, `{"step_seq":8,"outcome":"ok","tool":"metrics","trust":"T2","content":{}}`)
	s.steps[3].RunID = "other"
	k := KernelRuns{Server: &api.Server{Store: s, Artifacts: arts}}
	state, err := k.RunState(ctx, "tenant", "run")
	if err != nil {
		t.Fatal(err)
	}
	records := state.Observations
	if len(records) != 2 || records[0].SourceRef != "run:run#obs:step2" || records[1].SourceRef != "run:run#obs:step4.1" {
		t.Fatalf("unexpected citations: %+v", records)
	}
	if records[0].Group() != records[1].Group() {
		t.Fatal("duplicated evidence counted independently")
	}
	for i := range records {
		r := &records[i]
		if r.SourceType != evidence.SourceTool || r.TrustTier != "T2" || r.Relation != evidence.RelCorrelates || r.WorkID != "work" || r.Summary != "metrics" || r.ArtifactRef == "" || !r.CapturedAt.Equal(now) {
			t.Fatalf("bad provenance %+v", *r)
		}
		if err := r.Normalize(now); err != nil {
			t.Fatal(err)
		}
	}
	env := evidence.ParseResult("run", "app", "COMPLETED", state.Result)
	_, hy, err := evidence.Adjudicate(evidence.DecisionScope{TenantID: "tenant", WorkID: "work", Generation: 1}, []evidence.ResultEnvelope{env}, records, now)
	if err != nil || len(hy) != 1 || len(hy[0].Decision.AcceptedEvidenceRefs) != 2 || hy[0].Decision.Verdict != evidence.DecisionInconclusive {
		t.Fatalf("correlation must remain noncausal: %+v %v", hy, err)
	}
}
