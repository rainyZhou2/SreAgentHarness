package sre

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/api"
	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/security"
	securitywire "go-sre-harness/internal/security/wire"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workapi"
	"go-sre-harness/internal/workbench"
	"go-sre-harness/internal/workengine"
	"go-sre-harness/internal/world"
)

func TestInferenceBreachPinsMachineGoal(t *testing.T) {
	runInferenceBreach(t, "")
}

func TestIncidentSignedGatewayAndReadback(t *testing.T) {
	runInferenceBreach(t, "healthy")
}

func TestIncidentSignedDriftAfterApproval(t *testing.T) {
	for _, change := range []string{"generation", "controller", "gateway", "storage", "missing-queue", "recovered", "device-replaced"} {
		t.Run(change, func(t *testing.T) { runInferenceBreach(t, change) })
	}
}

func runInferenceBreach(t *testing.T, scenario string) {
	t.Helper()
	ingress := scenario != ""
	tpl := InferenceLatencyTemplate()
	for _, name := range []string{"serving.scale_prefill", "serving.scale_decode"} {
		if !slices.Contains(tpl.Stages[1].Action.Allowed, name) {
			t.Errorf("template rejects %s", name)
		}
	}
	dir := t.TempDir()
	ks, err := localstore.Open(filepath.Join(dir, "kernel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer ks.Close()
	s, err := cpsql.OpenSharedSQLite(t.Context(), ks.SQLite())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	dryRun := false
	fk := &fakeKube{gpus: 1, pendingRollout: true, gen: 7, image: "checkout:v2", anno: map[string]string{revisionAnno: "2", replicaOwner: "sre-harness"}}
	ksrv := serve(t, fk.handler)
	var gatewayReads atomic.Int32
	var unavailable atomic.Bool
	prom := serve(t, func(w http.ResponseWriter, r *http.Request) {
		v := "6"
		if expr := r.URL.Query().Get("query"); strings.Contains(expr, "gateway_") {
			gatewayReads.Add(1)
			if scenario == "gateway" && unavailable.Load() && strings.Contains(expr, "west") {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if strings.Contains(expr, "satisfied") {
				v = "0.8"
			}
			if strings.Contains(expr, "timestamp(") {
				v = r.URL.Query().Get("time")
			}
		}
		if strings.Contains(r.URL.Query().Get("query"), "storage_latency") {
			v = "0.01"
			if unavailable.Load() {
				v = "1.2"
			}
		}
		if strings.Contains(r.URL.Query().Get("query"), "num_requests_waiting") {
			v = "16"
			if unavailable.Load() {
				switch scenario {
				case "missing-queue":
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				case "recovered":
					v = "0"
				}
			}
		}
		if strings.HasPrefix(r.URL.Query().Get("query"), "timestamp(DCGM") {
			resp := gpuTestResponse(r, 6)
			if scenario == "device-replaced" && unavailable.Load() {
				rows := resp["data"].(map[string]any)["result"].([]map[string]any)
				rows[0]["metric"].(map[string]string)["UUID"] = "GPU-replacement"
			}
			writeJSON(w, resp)
			return
		}
		sample := vec(v, map[string]string{})
		if at := r.URL.Query().Get("time"); at != "" {
			sample["value"] = []any{json.Number(at), v}
		}
		writeJSON(w, map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": []any{sample}}})
	})
	svc := InferenceService{Ref: "service://prod/model", Engine: "vllm", Selector: `namespace="prod"`, TTFTSLO: 0.5, TPOTSLO: 0.05, GPUsPerReplica: 1, Cost: &CostModel{GPUHourUSD: 4, MaxHourlyUSD: 64}, Prefill: &ServingPool{Ref: "deployment://prod/checkout", Selector: `role="prefill"`, MaxReplicas: 8}}
	if scenario == "storage" {
		svc.DiagnosticSignals = []DiagnosticSignal{{Layer: "storage", Metric: "storage_latency", Max: 0.1}}
	}
	if ingress {
		svc.Ingress = ingressTestService(IngressModeEnforce, IngressStratum{ID: "west", Selector: `region="west"`}).Ingress
	}
	set, err := Build(Config{Tenant: "acme", Kubernetes: &KubernetesConfig{HTTPConfig: capability.HTTPConfig{URL: ksrv.URL}, DryRun: &dryRun, Namespaces: []string{"prod"}}, AIInfra: &AIInfraConfig{Prometheus: capability.HTTPConfig{URL: prom.URL}, Inference: []InferenceService{svc}}}, capability.Options{})
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := securitywire.New(s, cpsql.NewSecurityRecorder(s), ks, securitywire.Config{}, security.ModeEnforce, obs.NewMetrics().Reg)
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.SetPolicyGate(policy.Default()); err != nil {
		t.Fatal(err)
	}
	options := workengine.Options{
		Policy: policy.Default(), ActionSecurity: runtime.Service,
		Store: s, SharedActivation: ks.AuthorizedActivation(s.CheckSharedActivation), Server: &api.Server{Store: ks}, Extensions: []plugin.WorkExtension{set}, Owner: "worker-a",
		Flags: workengine.Flags{Actions: true, RequireKnownTarget: true, RequireDistinctApprover: true,
			ActionAllowlist: []string{"serving.scale_prefill"}, ActionScope: []string{svc.Prefill.Ref}},
	}
	if ingress {
		options.Config.IncidentPolicies = []duty.Policy{{Tenant: "acme", Subject: svc.Ref, EscalateTo: "oncall", Levels: []duty.Level{{Name: "normal"}}, AckSeconds: 60, HandoffSeconds: 300, UpdateSeconds: 600, SymptomSource: "inference", SymptomType: "inference.ttft_breach"}}
		options.Config.EventSources = map[string]eventing.SourcePolicy{"inference": {SecretEnv: "TEST_INGRESS_SIGNING", RequireSigned: true}}
		t.Setenv("TEST_INGRESS_SIGNING", cpkit.NewID())
	}
	engine, err := workengine.New(options)
	if err != nil {
		t.Fatal(err)
	}
	ev := eventing.Envelope{ID: "breach", TenantID: "acme", Source: "inference", Type: "inference.ttft_breach", SubjectRef: svc.Ref, DedupKey: "one", OccurredAt: time.Now().UTC(), Labels: map[string]string{"slo": "999", "target": "deployment://prod/other"}}
	var rec eventing.Record
	if ingress {
		rec = ingestSignedBreach(t, engine.API, s, ev)
	} else {
		rec, _, err = engine.Ingestor.Ingest(ctx, ev)
	}
	if err != nil || rec.WorkID == "" {
		t.Fatalf("ingest %v %+v", err, rec)
	}
	w, err := s.GetWork(ctx, "acme", rec.WorkID)
	if err != nil {
		t.Fatal(err)
	}
	if w.Goal.Success == nil || !w.Template.RequireMachineSuccess {
		t.Fatalf("missing recovery goal: %+v", w.Goal)
	}
	if ingress {
		state, err := s.IncidentDuty(ctx, "acme", w.ID)
		if err != nil || state == nil || state.FirstSymptomAt == nil || !state.FirstSymptomAt.Equal(ev.OccurredAt) || state.DetectedAt == nil {
			t.Fatal(state, err)
		}
	}
	want := map[string]float64{"ttft_p95": 0.5, "tpot_p95": 0.05, "hourly_cost_usd": 64, "ttft_request_rate": 0}
	if ingress {
		delete(want, "ttft_request_rate")
		want["ingress_effective_rps"] = 1
		want["ingress_satisfied_ratio"] = 0.99
		want["ingress_stratum_ratio:west"] = 0.99
	}
	for _, obj := range w.Goal.Success.AllOf {
		if obj.TargetRef != svc.Ref || obj.Optional {
			t.Errorf("unexpected objective %+v", obj)
		}
		if threshold, ok := want[obj.Metric.Query]; ok && threshold == obj.Metric.Threshold {
			delete(want, obj.Metric.Query)
		}
	}
	if len(want) > 0 {
		t.Errorf("missing %v", want)
	}
	if !slices.Contains(w.Goal.SubjectRefs, svc.Prefill.Ref) || slices.Contains(w.Goal.SubjectRefs, ev.Labels["target"]) {
		t.Errorf("unbound scope %v", w.Goal.SubjectRefs)
	}
	a := w.Template.Stages[1].Action
	if !slices.Equal(a.Allowed, []string{"serving.scale_prefill"}) || a.TargetByAction["serving.scale_prefill"].Target != svc.Prefill.Ref {
		t.Fatalf("unrestricted actions: %+v", a)
	}
	if !ingress {
		checkRecoveryReplay(t, w, svc.Ref)
	} else if !slices.ContainsFunc(w.Goal.Success.AllOf, func(o outcome.Objective) bool { return o.ID == "stratum_west" }) {
		t.Fatal("unbound gateway stratum")
	}
	env := plugin.WorkEnv{
		UpsertEntity: func(ctx context.Context, e world.Entity) error {
			_, err := s.UpsertEntity(ctx, e, time.Now())
			return err
		},
		AssertFact: func(ctx context.Context, f world.Fact) error { _, _, err := s.AssertFact(ctx, f); return err },
	}
	if err := set.CollectOnce(ctx, env, "kubernetes", "topology"); err != nil {
		t.Fatal(err)
	}
	engine.Orch.Runs = inferenceRun{}
	for j := 0; j < 8; j++ {
		if n, err := engine.Orch.Tick(ctx); err != nil {
			t.Fatal(err)
		} else if n == 0 {
			break
		}
	}
	actions, err := s.ListActions(ctx, "acme", w.ID)
	if err != nil || len(actions) != 1 {
		w, _ := s.GetWork(ctx, "acme", rec.WorkID)
		t.Fatalf("actions=%v err=%v status=%s stage=%d", actions, err, w.Status, w.Stage)
	}
	got := actions[0]
	if got.State != action.StateWaitingApproval || got.TargetRef != svc.Prefill.Ref || got.TargetUID != "checkout-uid" || got.TargetVersion != "7" || got.RunID != "01a26b05-4128-771c-bbb1-02ee1bbcd3c2" || len(fk.patches) != 0 {
		t.Fatalf("unexpected approval: %+v", got)
	}
	holds, err := s.ActiveReservations(ctx, "acme", 20)
	if err != nil || len(holds) != 0 {
		t.Fatalf("pending approval consumed quota: %+v %v", holds, err)
	}
	options.Owner = "worker-b"
	resumed, err := workengine.New(options)
	if err != nil {
		t.Fatal(err)
	}
	resumed.Orch.Runs = inferenceRun{}
	resumed.Actions.RequireEffectVerification = true
	if _, err := resumed.Actions.Decide(ctx, "acme", got.ID, "approver", "approve", got.IntentHash, "", w.OwnerActor); err != nil {
		t.Fatal(err)
	}
	preflightReads := gatewayReads.Load()
	switch scenario {
	case "controller":
		fk.mu.Lock()
		fk.anno[replicaOwner] = "other"
		fk.mu.Unlock()
	case "generation":
		fk.mu.Lock()
		fk.gen++
		fk.mu.Unlock()
	case "gateway", "storage", "missing-queue", "recovered", "device-replaced":
		unavailable.Store(true)
	}
	if err := s.WakeWork(ctx, "acme", w.ID, "approval", "user", "approver", nil); err != nil {
		t.Fatal(err)
	}
	for _, worker := range []*workengine.Engine{resumed, engine, resumed} {
		if _, err := worker.Orch.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	updated, err := s.GetAction(ctx, "acme", got.ID)
	if err != nil {
		t.Fatal(err)
	}
	fk.mu.Lock()
	patches, replicas := len(fk.patches), fk.replicas
	fk.mu.Unlock()
	if ingress && scenario != "healthy" {
		if patches != 0 || updated.State != action.StateRejected && updated.State != action.StateFailed {
			t.Fatalf("drift after approval: state=%s, patches=%d", updated.State, patches)
		}
		if holds, err := s.ActiveReservations(ctx, "acme", 20); err != nil || len(holds) != 0 {
			t.Fatal(holds, err)
		}
		return
	}
	if patches != 1 || replicas != 4 || updated.State != action.StateVerifying {
		t.Fatalf("after handoff: writes=%d replicas=%d state=%s reason=%s err=%s", patches, replicas, updated.State, updated.Reason, updated.LastError)
	}
	holds, err = s.ActiveReservations(ctx, "acme", 20)
	if err != nil || len(holds) != 2 {
		t.Fatalf("missing capacity and hourly budget holds after handoff: %+v %v", holds, err)
	}
	for _, h := range holds {
		if h.Owner != got.ID || h.WorkID != w.ID || h.WorkGeneration != w.Generation {
			t.Fatalf("wrong owner: %+v", h)
		}
	}
	fk.mu.Lock()
	fk.pendingRollout = false
	fk.mu.Unlock()
	verified, err := resumed.Actions.VerifyEffect(ctx, "acme", got.ID, time.Now().Add(time.Minute))
	if err != nil || verified.State != action.StateVerified {
		t.Fatalf("ready after handoff: %s %v", verified.State, err)
	}
	if ingress && (preflightReads == 0 || gatewayReads.Load() <= preflightReads) {
		t.Fatalf("gateway evidence was not rechecked at preflight and dispatch: %d", gatewayReads.Load())
	}
	if holds, err = s.ActiveReservations(ctx, "acme", 20); err != nil || len(holds) != 0 {
		t.Fatalf("holds after convergence: %+v %v", holds, err)
	}
	ev.TenantID = "other"
	if r, _, err := engine.Ingestor.Ingest(ctx, ev); err != nil || r.WorkID != "" {
		t.Errorf("tenant leak: %+v %v", r, err)
	}
}

type inferenceRun struct{}

func (inferenceRun) ReserveRun(context.Context, orchestration.RunRequest) (string, error) {
	return "01a26b05-4128-771c-bbb1-02ee1bbcd3c2", nil
}
func (inferenceRun) ActivateRun(context.Context, work.RunActivation) error { return nil }
func (inferenceRun) CancelRun(context.Context, string, string, string, string, string) error {
	return nil
}
func (inferenceRun) RunState(context.Context, string, string) (orchestration.RunState, error) {
	return orchestration.RunState{Status: "COMPLETED", Terminal: true, Succeeded: true, Result: []byte(`{"answer":"scale","proposed_action":{"name":"serving.scale_prefill","target":"service://prod/model","args":{"replicas":4}}}`)}, nil
}

func checkRecoveryReplay(t *testing.T, w work.Work, service string) {
	t.Helper()
	for _, traffic := range []float64{1, 0} {
		cases, err := workbench.LoadCases("../../bench/cases/008_inference_ttft_queue_saturation.json")
		if err != nil {
			t.Fatal(err)
		}
		c := cases[0]
		c.Templates = []work.Template{w.Template}
		c.Work = &workbench.WorkSpec{Kind: w.Kind, Title: w.Title, Template: w.Template.ID, Goal: w.Goal}
		c.Runs[0].Result = bytes.ReplaceAll(c.Runs[0].Result, []byte("deployment://prod/llama"), []byte(service))
		c.Runs = append(c.Runs, workbench.ScriptedRun{Stage: "review", Result: json.RawMessage(`{"answer":"review"}`)})
		c.Metrics = append(c.Metrics,
			workbench.Series{Source: "inference", Query: "ttft_request_rate", Points: []workbench.Point{{V: traffic}}},
			workbench.Series{Source: "inference", Query: "queue_depth", Points: []workbench.Point{{V: 1}}})
		c.Expect = workbench.Expect{}
		result, err := (&workbench.Runner{}).Run(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		if traffic > 0 && (result.Status != work.StatusSucceeded || result.Scorecard.VerifiedBy != "machine" || result.Scorecard.Runs != 2 || !slices.Contains(result.Actions, "serving.scale_prefill:VERIFIED")) {
			t.Fatalf("recovery status=%s reason=%s actions=%v runs=%d verified=%s", result.Status, result.Reason, result.Actions, result.Scorecard.Runs, result.Scorecard.VerifiedBy)
		}
		if traffic == 0 && result.Status == work.StatusSucceeded {
			t.Fatal("recovered with no traffic")
		}
	}
}

func ingestSignedBreach(t *testing.T, api *workapi.API, s *cpsql.Store, ev eventing.Envelope) eventing.Record {
	t.Helper()
	mux := http.NewServeMux()
	api.Register(mux)
	data, err := json.Marshal(ev.Wire())
	if err != nil {
		t.Fatal(err)
	}
	var first string
	for _, want := range []int{403, 202, 200} {
		req := httptest.NewRequest("POST", "/api/events", bytes.NewReader(data))
		if want != 403 {
			req.Header.Set(eventing.SignatureHeader, eventing.Sign([]byte(os.Getenv("TEST_INGRESS_SIGNING")), data))
		}
		principal := auth.Principal{Tenant: ev.TenantID, Subject: "ingress", Roles: []auth.Role{auth.Service}, Scope: &auth.Scope{Resources: []string{ev.SubjectRef}}}
		out := httptest.NewRecorder()
		mux.ServeHTTP(out, req.WithContext(auth.WithPrincipal(req.Context(), principal)))
		if out.Code != want {
			t.Fatalf("ingest %d %s", out.Code, out.Body.String())
		}
		if want != 403 {
			var item struct {
				ID string `json:"inbox_id"`
			}
			if err := json.Unmarshal(out.Body.Bytes(), &item); err != nil || item.ID == "" || first != "" && first != item.ID {
				t.Fatal("duplicate created a second inbox item", err)
			}
			first = item.ID
		}
	}
	rec, err := s.GetEvent(t.Context(), ev.TenantID, first)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}
