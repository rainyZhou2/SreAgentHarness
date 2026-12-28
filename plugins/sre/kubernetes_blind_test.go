//go:build kube_blind

package sre

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/lifecyclehttp"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workengine"
	"go-sre-harness/internal/world"
)

const (
	labTarget  = "configmap://blind/routes"
	labSubject = "service://blind/checkout"
)

func labTemplate(id string, kind work.Kind) work.Template {
	return work.Template{ID: id, Kind: kind, Version: 1, RequireMachineSuccess: true, RequireFailback: kind == work.KindRequest,
		Stages: []work.Stage{
			{ID: "diagnose", Type: work.StageRun, Phase: "investigate", Run: &work.RunSpec{Goal: "Assess checkout dependency health and available routing policies"}},
			{ID: "apply", Type: work.StageAction, Phase: "mitigate", Action: &work.ActionSpec{FromProposal: "diagnose", Allowed: []string{"config.transition"}}},
			{ID: "verify", Type: work.StageVerify, Phase: "verify", Verify: &work.VerifySpec{RecheckEvery: cpkit.Duration(5 * time.Second), Timeout: cpkit.Duration(70 * time.Second)}},
		}}
}

func labGrant(key string) orchestration.LifecycleGrant {
	return orchestration.LifecycleGrant{
		Environment: "staging", IncidentTemplate: "relief", IncidentVersion: 1, CorrectionTemplate: "repair", CorrectionVersion: 1,
		Action: "config.transition", ActionVersion: "1", Subject: labSubject, Target: labTarget, Field: "data." + key,
		IncidentBefore: "primary", IncidentAfter: "reserve", CorrectionAfter: "adaptive", Objective: "errors", Owner: "oncall",
		StableFor: cpkit.Duration(12 * time.Second), DueAfter: cpkit.Duration(time.Hour)}
}

func labIncident() orchestration.CreateRequest {
	return orchestration.CreateRequest{TenantID: "blind", ActorID: "oncall", Kind: work.KindIncident, Title: "checkout failures",
		TemplateID: "relief", IdempotencyKey: cpkit.NewID(), Goal: work.GoalSpec{Intent: "restore checkout", SubjectRefs: []string{labSubject, labTarget},
			Labels: map[string]string{"environment": "staging"}, Constraints: work.Constraints{ProductionWrites: work.WritesApprovalRequired},
			Success: &outcome.Spec{StableFor: cpkit.Duration(12 * time.Second), AllOf: []outcome.Objective{{
				ID: "errors", Kind: outcome.KindMetric, TargetRef: labSubject, Window: cpkit.Duration(8 * time.Second), Freshness: cpkit.Duration(2 * time.Second), MinSamples: 5,
				Metric: &outcome.MetricExpr{Source: "checkout", Query: "checkout_errors", Operator: outcome.OpLTE, Threshold: 0.01, Aggregate: outcome.AggAll}}}}}}
}

type labReceipt struct {
	WorkID, Key, Decision, UID, Before, After, ActionID, IntentHash string
	Review                                                          *workengine.ReviewTrial
	Checkpoint                                                      json.RawMessage
	Replay                                                          json.RawMessage
}

func labCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestKubernetesBlind(t *testing.T) {
	root := os.Getenv("HARNESS_BLIND_DIR")
	if !filepath.IsAbs(root) {
		t.Fatal("run via scripts/blind/run.py in an isolated cluster")
	}
	file := func(name string) string { return filepath.Join(root, name) }
	var endpoints map[string]string
	raw, err := os.ReadFile(file("endpoints.json"))
	labCheck(t, err)
	labCheck(t, json.Unmarshal(raw, &endpoints))
	for _, key := range []string{"api", "live", "observer-inventory", "observer-pricing"} {
		u, err := url.Parse(endpoints[key])
		if err != nil || u.Scheme != "https" || u.Hostname() != "127.0.0.1" || u.Port() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			t.Fatalf("invalid lab endpoint %s", key)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 110*time.Second)
	defer cancel()
	cert, err := os.ReadFile(file("tls.crt"))
	labCheck(t, err)
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(cert) {
		t.Fatal("invalid CA")
	}
	client := &http.Client{Timeout: 4 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}, CheckRedirect: rejectLabRedirect}
	defer client.CloseIdleConnections()
	runs := &labRuns{probe: labProbe{client, endpoints["live"]}, socket: os.Getenv("HARNESS_BLIND_SOCKET"), model: os.Getenv("HARNESS_BLIND_MODEL")}
	phase := os.Getenv("HARNESS_BLIND_PHASE")
	var id string
	switch phase {
	case "incident":
	case "correction":
		var prior labReceipt
		raw, err := os.ReadFile(file("incident.json"))
		labCheck(t, err)
		labCheck(t, json.Unmarshal(raw, &prior))
		var p struct {
			Correction string `json:"correction_id"`
		}
		labCheck(t, json.Unmarshal(prior.Checkpoint, &p))
		if p.Correction == "" || prior.Key != "inventory" && prior.Key != "pricing" {
			t.Fatal("missing correction")
		}
		runs.correctionKey, id = prior.Key, p.Correction
	default:
		t.Fatal("invalid phase")
	}
	rules := []ConfigTransition{}
	for _, key := range []string{"inventory", "pricing"} {
		if id == "" {
			rules = append(rules, ConfigTransition{labTarget, key, "primary", "reserve"})
		} else if key == runs.correctionKey {
			rules = append(rules, ConfigTransition{labTarget, key, "reserve", "adaptive"})
		}
	}
	k, err := newKubernetes(KubernetesConfig{HTTPConfig: capability.HTTPConfig{URL: endpoints["api"], CAFile: file("api.crt"), TokenFile: file("writer"), Timeout: capability.Duration(4 * time.Second)}, Namespaces: []string{"blind"}, DryRun: new(bool), ConfigTransitions: rules})
	labCheck(t, err)
	ex := k.changes()
	state, _, err := ex.read(ctx, labTarget)
	labCheck(t, err)
	db, err := cpsql.OpenSQLite(file("lab.db"))
	labCheck(t, err)
	defer func() { labCheck(t, db.Close()) }()
	now := time.Now().UTC()
	_, err = db.UpsertEntity(ctx, world.Entity{TenantID: "blind", Ref: labTarget, Kind: "configmap", Source: "kubernetes", Attributes: map[string]string{action.AttrUID: state.Metadata.UID}}, now)
	labCheck(t, err)
	_, _, err = db.AssertFact(ctx, world.Fact{TenantID: "blind", SubjectRef: labTarget, Predicate: "resource_version", Value: state.Metadata.ResourceVersion, Source: "kubernetes", TrustTier: world.TrustFirstParty, ObservedAt: now, ValidFrom: now})
	labCheck(t, err)
	ws := &world.Service{Store: db, Clock: time.Now}
	ev := &outcome.Evaluator{Metrics: outcome.MetricSourceMap{"checkout": runs.probe}, States: orchestration.WorldFacts{World: ws}, Events: db}
	reg := action.NewRegistry()
	labCheck(t, reg.Register(ex))
	acts := &action.Runtime{Store: db, Registry: reg, World: ws, Outcomes: ev, Clock: time.Now, Identity: action.WorldIdentity{World: ws}, RequireEffectVerification: true, RequireDistinctApprover: true, Allowed: []string{"config.transition"}, Scope: []string{labTarget}, Policy: policy.Engine{Version: "blind-v1", Environment: "staging"}}
	catalog, err := orchestration.NewCatalog([]work.Template{labTemplate("relief", work.KindIncident), labTemplate("repair", work.KindRequest)})
	labCheck(t, err)
	svc := &orchestration.Service{Store: db, Actions: acts, Runs: runs, Catalog: catalog, Clock: time.Now}
	if id == "" {
		w, _, err := svc.Create(ctx, labIncident())
		labCheck(t, err)
		id = w.ID
	}
	orch := &orchestration.Orchestrator{Store: db, Runs: runs, Actions: acts, Evaluator: ev, Clock: time.Now, Owner: "lab", RunPoll: time.Second}
	rec := &orchestration.Reconciler{Store: db, Actions: acts, Clock: time.Now}
	var observer *lifecyclehttp.Client
	var lifecycle *orchestration.Lifecycle
	receipt := labReceipt{WorkID: id, UID: state.Metadata.UID, Before: state.Metadata.ResourceVersion}
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	last := ""
	for {
		_, err := rec.FireDue(ctx)
		labCheck(t, err)
		_, err = orch.Tick(ctx)
		labCheck(t, err)
		w, err := db.GetWork(ctx, "blind", id)
		labCheck(t, err)
		a, err := db.LatestWorkAction(ctx, "blind", id)
		if !errors.Is(err, action.ErrNotFound) {
			labCheck(t, err)
		}
		status := fmt.Sprintf("%s stage=%d action=%s", w.Status, w.Stage, a.State)
		if last != status {
			t.Log(time.Now().UTC(), status)
			last = status
		}
		if w.Status == work.StatusBlocked || w.Status == work.StatusSuspended || w.Status.Terminal() && w.Status != work.StatusSucceeded || runs.state.Status == "FAILED" {
			t.Fatalf("work stopped: %s %s %s", status, w.StageState, runs.state.FailureReason)
		}
		if a.State == action.StateWaitingApproval && observer == nil {
			key := runs.selected
			g := labGrant(key)
			observer, err = lifecyclehttp.New(lifecyclehttp.Endpoint{URL: endpoints["observer-"+key], CAFile: file("tls.crt"), TokenFile: file("token")})
			labCheck(t, err)
			defer observer.Close()
			lifecycle, err = orchestration.NewLifecycle(svc, "blind", "verifier", []orchestration.LifecycleGrant{g}, observer)
			labCheck(t, err)
			reviewLabChange(t, ctx, svc, observer, w, a, runs, g, &receipt)
		}
		if lifecycle != nil && (w.Status == work.StatusSucceeded || w.Status == work.StatusVerifying && phase == "correction") {
			labCheck(t, lifecycle.Advance(ctx, id))
			if phase == "correction" && w.Status == work.StatusVerifying {
				cp, err := db.LifecycleCheckpoint(ctx, "blind", id)
				labCheck(t, err)
				if cp.Seq > 0 {
					receipt.Replay = cp.Payload
				}
			}
		}
		if w.Status == work.StatusSucceeded {
			checkpoint, err := db.LifecycleCheckpoint(ctx, "blind", id)
			labCheck(t, err)
			if !checkpoint.Closed || a.State != action.StateVerified || a.ID != receipt.ActionID || a.Inspect == nil || a.Inspect.ObservedVersion == receipt.Before {
				t.Fatalf("unverified closure: %s %s", status, checkpoint.Payload)
			}
			receipt.After, receipt.Checkpoint = a.Inspect.ObservedVersion, checkpoint.Payload
			raw, err := json.MarshalIndent(receipt, "", "  ")
			labCheck(t, err)
			labCheck(t, os.WriteFile(file(phase+".json"), raw, 0600))
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timeout %s %s", status, w.StageState)
		case <-ticker.C:
		}
	}
}

func TestBlindContract(t *testing.T) {
	inc, fix := labTemplate("relief", work.KindIncident), labTemplate("repair", work.KindRequest)
	_, err := orchestration.NewCatalog([]work.Template{inc, fix})
	labCheck(t, err)
	req := labIncident()
	labCheck(t, req.Goal.Success.Normalize())
	labCheck(t, inc.ValidateGoal(req.Goal))
	if !fix.RequireFailback || !inc.RequireMachineSuccess || labGrant("pricing").StableFor.D() <= 2*fix.Stages[2].Verify.RecheckEvery.D() {
		t.Fatal("incompatible acceptance windows")
	}
}

func reviewLabChange(t *testing.T, ctx context.Context, svc *orchestration.Service, observer *lifecyclehttp.Client,
	w work.Work, a action.Record, runs *labRuns, g orchestration.LifecycleGrant, receipt *labReceipt) {
	t.Helper()
	a, err := svc.Store.ClaimReview(ctx, "blind", a.ID, a.Version)
	labCheck(t, err)
	obs, err := observer.Review(ctx, w, a)
	labCheck(t, err)
	diff := action.FieldDiff{Field: g.Field, Before: g.IncidentBefore, After: g.IncidentAfter}
	template := g.IncidentTemplate
	if w.Kind == work.KindRequest {
		template = g.CorrectionTemplate
		diff.Before, diff.After = g.IncidentAfter, g.CorrectionAfter
	}
	grant := workengine.ReviewGrant{Tenant: "blind", Template: template, TemplateVersion: 1, Stage: "apply", Action: g.Action, ActionVersion: "1", Target: g.Target, Diff: diff}
	if !grant.SupportsTrial(w, a, obs, time.Now()) || a.TargetUID != receipt.UID || a.TargetVersion != receipt.Before {
		t.Fatal("review blocked")
	}
	receipt.Key, receipt.Decision, receipt.Review, receipt.ActionID, receipt.IntentHash = runs.selected, runs.choice, obs.Trial, a.ID, a.IntentHash
	if w.Template.RequireFailback {
		_, err = svc.CorrectionProof(ctx, w, a)
		labCheck(t, err)
	}
	digest, err := cpkit.Hash(obs)
	labCheck(t, err)
	_, err = svc.Actions.DecideReviewed(ctx, "blind", a.ID, action.ReviewedDecision{
		ActionVersion: a.Version, WorkVersion: w.Version, Approver: "lab-trial-policy", Decision: "approve",
		IntentHash: a.IntentHash, Comment: "bound comparison passed", WorkOwner: w.OwnerActor, ReviewDigest: digest,
	})
	labCheck(t, err)
}
