package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	contracts "go-sre-harness/internal/store"
)

type inspectionStore struct {
	projectionStore
	requests []contracts.ModelRequestView
	events   []domain.Event
	flow     domain.FlowSnapshot
}

func (s *inspectionStore) ListModelRequests(context.Context, string, string) ([]contracts.ModelRequestView, error) {
	return s.requests, nil
}
func (s *inspectionStore) ListEvents(context.Context, string, string, int64, int) ([]domain.Event, error) {
	return s.events, nil
}
func (s *inspectionStore) LoadFlow(_ context.Context, _, id string) (domain.FlowSnapshot, error) {
	if id != "r" {
		return domain.FlowSnapshot{}, domain.ErrNotFound
	}
	return s.flow, nil
}

const inspectionURL = "/api/runs/r/inspection?work_id=w&generation=2&stage_id=investigate"

func inspectionFixture(t *testing.T) (*inspectionStore, http.Handler) {
	t.Helper()
	arts := artifact.NewMemory()
	put := func(kind string, v any) (string, string) {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		ref, digest, err := arts.Put(t.Context(), "t1", kind, b)
		if err != nil {
			t.Fatal(err)
		}
		return ref, digest
	}
	s := &inspectionStore{}
	s.run = domain.Run{TenantID: "t1", ID: "r", InitiatorType: "work", WorkOwner: &domain.WorkRunOwner{WorkID: "w", Generation: 2, StageID: "investigate"}, Version: 5, LastEventSeq: 1}
	for i := 1; i <= 2; i++ {
		in, ih := put("tool-input", domain.ToolCall{Name: "lookup", Args: json.RawMessage(`{"labels":{"service":"secret-` + string(rune('0'+i)) + `"},"token":"private-token"}`)})
		out, oh := put("observation", domain.Observation{Tool: "lookup", ToolVersion: "1", Outcome: "ok", StepSeq: int64(i), Content: json.RawMessage(`{"private":"secret-value"}`)})
		s.steps = append(s.steps, domain.Step{ID: string(rune('a' + i)), Seq: int64(i), Kind: domain.StepTool, RunID: "r", TenantID: "t1", InputRef: in, InputHash: ih, OutputRef: &out, OutputHash: &oh, Status: domain.StepSucceeded, FlowNodeID: "investigate"})
	}
	snap := "snapshot-3"
	_, man := cognitive.DefaultAssembler().Build(cognitive.ReasoningInput{ContextSnapshotID: snap, Goal: "private-goal", Evidence: []domain.Evidence{{Key: "private-key", Version: 5, Content: "secret-evidence"}}, Observations: []domain.Observation{{StepSeq: 1, Tool: "lookup", Outcome: "ok", Content: json.RawMessage(`{"a":1}`)}}}, "primary")
	ref, _ := put("prompt-manifest", man)
	out, oh := put("decision", domain.Decision{ModelRequestID: "m1", ManifestRef: ref, RenderedRequestHash: man.RenderedRequestHash, ContextSnapshotID: snap, ReasonSummary: "private-thought"})
	s.steps = append(s.steps, domain.Step{ID: "d", Seq: 3, Kind: domain.StepReason, RunID: "r", TenantID: "t1", Status: domain.StepSucceeded, OutputRef: &out, OutputHash: &oh, ContextSnapshotID: &snap}, domain.Step{ID: "e", Seq: 4, Kind: domain.StepReason, RunID: "r", TenantID: "t1", Status: domain.StepRunning})
	cost := int64(12)
	usage := "REPORTED"
	s.requests = []contracts.ModelRequestView{{ID: "m1", StepID: "d", Status: "SUCCEEDED", RequestHash: man.RenderedRequestHash, ManifestRef: ref, ModelAlias: "primary", Attempts: []contracts.ModelAttemptView{{AttemptNo: 1, Status: "SUCCEEDED", Model: "model-1", EndpointID: "route-1", CostMicros: &cost, UsageState: &usage}}}}
	s.approvals = []domain.ApprovalRequest{{StepID: "c", ID: "approval1", Status: "APPROVED", Target: "private-target", RiskClass: domain.RiskR2, RequiredApprovals: 1}}
	s.events = []domain.Event{{Seq: 1, TenantID: "t1", RunID: "r", StepID: &s.steps[1].ID, Type: "effect.confirmed", CommittedAt: time.Now(), Payload: json.RawMessage(`{"target":"secret-url"}`)}}
	s.flow = domain.FlowSnapshot{RunID: "r", State: json.RawMessage(`{"spec":{"nodes":[{"id":"investigate","type":"agent","prompt":"secret-plan","next":[{"to":"finish","when":"secret-expression"}]},{"id":"finish","type":"end"}]},"nodes":{"investigate":{"status":"SUCCEEDED"}}}`)}
	return s, (&Server{Store: s, Artifacts: arts}).Handler()
}

func inspectHTTP(h http.Handler, tenant, path string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("X-Tenant-ID", tenant)
	req.Header.Set("X-Actor-ID", "alice")
	req.Header.Set("X-Roles", "operator")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func TestInspectionScopedAndRedacted(t *testing.T) {
	s, h := inspectionFixture(t)
	rr := inspectHTTP(h, "t1", inspectionURL)
	if rr.Code != 200 || rr.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("status %d: %s", rr.Code, rr.Body)
	}
	for _, term := range []string{"private-", "secret-", "RUNNING", "://", "token\""} {
		if strings.Contains(rr.Body.String(), term) {
			t.Fatalf("unexpected data %q", term)
		}
	}
	for _, term := range []string{"obs:step1", "/labels/service", "changed", "effect.confirmed", "APPROVED", "finish", "model-1", "route-1", `"cost_micros":12`, `"selected":true`, `"section_tokens"`} {
		if !strings.Contains(rr.Body.String(), term) {
			t.Errorf("missing %q: %s", term, rr.Body)
		}
	}
	for _, path := range []string{strings.Replace(inspectionURL, "generation=2", "generation=3", 1), strings.Replace(inspectionURL, "work_id=w", "work_id=x", 1), strings.Replace(inspectionURL, "investigate", "another", 1)} {
		if got := inspectHTTP(h, "t1", path); got.Code != 404 {
			t.Fatalf("wrong binding %d %s", got.Code, got.Body)
		}
	}
	if got := inspectHTTP(h, "other", inspectionURL); got.Code != 404 {
		t.Fatalf("foreign tenant %d", got.Code)
	}
	s.requests[0].RequestHash = "wrong"
	if got := inspectHTTP(h, "t1", inspectionURL); got.Code != 200 || strings.Contains(got.Body.String(), "retention") || !strings.Contains(got.Body.String(), "manifest_mismatch") {
		t.Fatalf("mismatched manifest %d %s", got.Code, got.Body)
	}
	s.steps[0].TenantID = "other"
	if got := inspectHTTP(h, "t1", inspectionURL); got.Code != 404 {
		t.Fatalf("foreign step %d", got.Code)
	}
}

func TestInspectionExportsOnlyCommittedPrefix(t *testing.T) {
	s, h := inspectionFixture(t)
	path := inspectionURL + "&version=5&through_step="
	rr := inspectHTTP(h, "t1", path+"1")
	if rr.Code != 200 {
		t.Fatalf("status %d %s", rr.Code, rr.Body)
	}
	var out struct {
		Schema  int `json:"schema_version"`
		Through int `json:"through_step"`
		Calls   []struct {
			Tool    string `json:"tool_hash"`
			Version string `json:"version_hash"`
		}
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil || out.Through != 1 || out.Schema != 3 || len(out.Calls) != 1 || out.Calls[0].Tool != artifact.Hash([]byte("lookup")) || out.Calls[0].Version != artifact.Hash([]byte("1")) || strings.Contains(rr.Body.String(), "secret") || strings.Contains(rr.Body.String(), "lookup") {
		t.Fatalf("bad fork file %s: %v", rr.Body, err)
	}
	for _, bad := range []string{path + "4", strings.Replace(path, "version=5", "version=4", 1) + "1"} {
		if got := inspectHTTP(h, "t1", bad); got.Code != 409 {
			t.Fatalf("stale export %d", got.Code)
		}
	}
	s.steps[0].InputHash = "invalid"
	if got := inspectHTTP(h, "t1", path+"2"); got.Code != 409 {
		t.Fatalf("corrupt artifact exported: %d", got.Code)
	}
}

func (s *inspectionStore) GetRun(_ context.Context, tenant, id string) (domain.Run, error) {
	if id == "child" {
		parent := "r"
		step := "d"
		return domain.Run{ID: id, TenantID: "t1", ParentRunID: &parent, ParentStepID: &step, InitiatorType: "system", FlowNodeID: "investigate", FlowDepth: 1, Version: 2}, nil
	}
	return s.run, nil
}

func TestInspectionFlowChildrenRequireCurrentAttemptMembership(t *testing.T) {
	s, h := inspectionFixture(t)
	s.flow.Generation = 2
	s.flow.Nodes = []domain.FlowNodeRun{{NodeID: "investigate", ChildRunID: "child", Attempt: 2, Status: "SUCCEEDED"}}
	rr := inspectHTTP(h, "t1", inspectionURL)
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), `"child_run_id":"child"`) {
		t.Errorf("child attempt missing %d %s", rr.Code, rr.Body)
	}
	path := strings.Replace(inspectionURL, "/r/", "/child/", 1)
	s.steps = nil
	s.requests = nil
	rr = inspectHTTP(h, "t1", path)
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), `"run_id":"child"`) {
		t.Errorf("child unavailable %d %s", rr.Code, rr.Body)
	}
	s.flow.Nodes = nil
	if rr := inspectHTTP(h, "t1", path); rr.Code != 404 {
		t.Errorf("old plan child exposed %d", rr.Code)
	}
}

func TestInspectionSeparatesUnresolvedAndSkippedFromCommittedCalls(t *testing.T) {
	s, h := inspectionFixture(t)
	s.steps[1].Status = domain.StepUnknown
	s.events[0].Type = "step.unknown"
	rr := inspectHTTP(h, "t1", inspectionURL)
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), `"status":"UNKNOWN"`) || !strings.Contains(rr.Body.String(), "step.unknown") ||
		!strings.Contains(rr.Body.String(), "APPROVED") || strings.Contains(rr.Body.String(), "obs:step2") {
		t.Fatalf("lost safety state %d %s", rr.Code, rr.Body)
	}
	if rr := inspectHTTP(h, "t1", inspectionURL+"&version=5&through_step=3"); rr.Code != 409 {
		t.Errorf("unknown exported %d", rr.Code)
	}
}

func TestInspectionBoundsAndCursor(t *testing.T) {
	s, h := inspectionFixture(t)
	if got := inspectHTTP(h, "t1", inspectionURL+"&through_step=2&version=9223372036854775808"); got.Code != 400 {
		t.Errorf("overflow accepted %d", got.Code)
	}
	if got := inspectHTTP(h, "t1", inspectionURL+"&generation=2"); got.Code != 400 {
		t.Errorf("ambiguous generation accepted %d", got.Code)
	}
	s.run.NextStepSeq = 258
	if got := inspectHTTP(h, "t1", inspectionURL); got.Code != 413 {
		t.Errorf("oversized request accepted %d", got.Code)
	}
}
