package api_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	gw "go-sre-harness/internal/gateway"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workbench/forkinput"
)

type inspectionProvider struct{}

func (inspectionProvider) ID() string { return "openai" }
func (inspectionProvider) Stream(_ context.Context, _ gw.Endpoint, _ gw.Request, emit gw.Sink) error {
	emit(gw.Event{Type: gw.EvStarted, ResolvedModel: "test-model"})
	emit(gw.Event{Type: gw.EvTextDelta, Text: "private-output"})
	emit(gw.Event{Type: gw.EvCompleted, FinishReason: "end_turn", Usage: &gw.Usage{InputTokens: 441, OutputTokens: 4}})
	return nil
}

func TestInspectCommittedSQLiteDecision(t *testing.T) {
	ctx := t.Context()
	db, err := localstore.Open(filepath.Join(t.TempDir(), "inspection.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	arts := artifact.NewMemory()
	owner := domain.WorkRunOwner{WorkID: "w", Generation: 2, StageID: "investigate"}
	var planned []domain.PlannedStep
	var observations []domain.Observation
	for seq, service := range []string{"primary", "fallback"} {
		args := json.RawMessage(fmt.Sprintf(`{"service":%q,"start":"2026-12-29T10:00:00Z","end":"2026-12-29T10:05:00Z"}`, service))
		raw, err := json.Marshal(domain.ToolCall{Name: "health.read", Args: args})
		if err != nil {
			t.Fatal(err)
		}
		ref, hash, err := arts.Put(ctx, "t1", "tool-input", raw)
		if err != nil {
			t.Fatal(err)
		}
		planned = append(planned, domain.PlannedStep{Kind: domain.StepTool, Executor: "tool", InputRef: ref, InputHash: hash, Intent: &domain.ActionIntent{
			ToolName: "health.read", ToolVersion: "1", InputHash: hash, RiskClass: domain.RiskR0, Target: service,
		}})
		observations = append(observations, domain.Observation{StepSeq: int64(seq), Tool: "health.read", ToolVersion: "1", Outcome: "ok", Args: args, TrustTag: "T2",
			Content: json.RawMessage(fmt.Sprintf(`{"ok":%t,"details":"private-observation"}`, seq == 1))})
	}
	planned = append(planned, domain.PlannedStep{Kind: domain.StepReason, Executor: "reasoner"})
	run, _, err := db.CreateRun(ctx, domain.CreateRunRequest{TenantID: "t1", WorkOwner: &owner, InitiatorType: "work", InitiatorID: "work:w", PendingActivation: true, InitialSteps: planned})
	if err != nil {
		t.Fatal(err)
	}
	activate := db.AuthorizedActivation(func(context.Context, *sql.Tx, work.RunActivation) error { return nil })
	if err := activate(ctx, work.RunActivation{TenantID: "t1", RunID: run.ID, WorkID: owner.WorkID, Generation: owner.Generation, StageID: owner.StageID}); err != nil {
		t.Fatal(err)
	}
	for _, obs := range observations {
		lease, err := db.ClaimStep(ctx, run.ID, "worker", time.Minute)
		if err != nil || lease.StepSeq != obs.StepSeq || lease.Kind != domain.StepTool {
			t.Fatalf("unexpected tool lease %v %v", lease.Kind, err)
		}
		raw, err := json.Marshal(obs)
		if err != nil {
			t.Fatal(err)
		}
		ref, hash, err := arts.Put(ctx, "t1", "observation", raw)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.CommitSuccess(ctx, lease, domain.StepSuccess{OutputRef: ref, OutputHash: hash}); err != nil {
			t.Fatal(err)
		}
	}
	lease, err := db.ClaimStep(ctx, run.ID, "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	ep := gw.OpenAICompatibleEndpoint("test-model", 32000, 16000)
	ep.Pricing = gw.Pricing{Version: "rate", InputPerMTok: 1, OutputPerMTok: 2}
	gateway := gw.New(gw.RoutePolicy{Endpoints: []gw.Endpoint{ep}, Aliases: map[string][]string{"primary": {ep.ID}}}, db, arts, gw.Admission{}, nil, inspectionProvider{})
	strategy := cognitive.LLM{Gateway: gateway, Artifacts: arts, Assembler: cognitive.DefaultAssembler(), Alias: "primary"}
	d, err := strategy.Decide(ctx, cognitive.ReasoningInput{Goal: "private-goal", Observations: observations, StepSeq: lease.StepSeq, ContextSnapshotID: lease.ContextSnapshotID, Call: cognitive.CallScope{RunID: run.ID, TenantID: "t1", WorkID: "w", StepID: lease.StepID, WorkerID: lease.WorkerID, FenceToken: lease.FenceToken, AttemptID: lease.AttemptID}})
	if err != nil {
		t.Fatal(err)
	}
	h := (&api.Server{Store: db, Artifacts: arts}).Handler()
	path := "/api/runs/" + run.ID + "/inspection?work_id=w&generation=2&stage_id=investigate"
	inspectHTTP := func(h http.Handler, tenant, path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Tenant-ID", tenant)
		req.Header.Set("X-Actor-ID", "alice")
		req.Header.Set("X-Roles", "operator")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}
	if rr := inspectHTTP(h, "t1", path); rr.Code != 200 || strings.Contains(rr.Body.String(), "test-model") {
		t.Fatalf("uncommitted model visible %d %s", rr.Code, rr.Body)
	}
	d.ContextSnapshotID = lease.ContextSnapshotID
	raw, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	ref, hash, err := arts.Put(ctx, "t1", "decision", raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CommitSuccess(ctx, lease, domain.StepSuccess{OutputRef: ref, OutputHash: hash, Complete: true, ResultRef: ref}); err != nil {
		t.Fatal(err)
	}
	rr := inspectHTTP(h, "t1", path)
	for _, want := range []string{`"seq":0`, `"seq":2`, `"path":"/service"`, `"retention"`, `"selected":true`, `"input_tokens":441`, `"step.succeeded"`, `"section_tokens"`, `"test-model"`} {
		if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), want) || strings.Contains(rr.Body.String(), "private-") {
			t.Fatalf("missing %s: %d %s", want, rr.Code, rr.Body)
		}
	}
	current, err := db.GetRun(ctx, "t1", run.ID)
	if err != nil {
		t.Fatal(err)
	}
	rr = inspectHTTP(h, "t1", fmt.Sprintf("%s&version=%d&through_step=0", path, current.Version))
	recording, err := forkinput.Decode(rr.Body.Bytes())
	if err != nil || len(recording.Calls) != 1 || recording.ThroughStep != 0 {
		t.Fatalf("invalid recording %v %s", err, rr.Body)
	}

	rr = inspectHTTP(h, "t1", fmt.Sprintf("%s&version=%d&through_step=2", path, current.Version))
	recording, err = forkinput.Decode(rr.Body.Bytes())
	if err != nil || len(recording.Calls) != 2 || recording.ThroughStep != 2 || recording.Calls[0].Window != "included" || recording.Calls[0].ArgsHash == recording.Calls[1].ArgsHash || recording.Calls[0].OutputHash == recording.Calls[1].OutputHash {
		t.Fatalf("invalid final fork %v %s", err, rr.Body)
	}
}
