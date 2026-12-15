package workbench

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
)

func searchBeijingCase(t *testing.T) Case {
	t.Helper()
	cs, err := LoadCases("testdata/search-beijing-p99.json")
	if err != nil {
		t.Fatal(err)
	}
	return cs[0]
}

func TestSearchBeijingReleaseScenarioEndToEnd(t *testing.T) {
	c := searchBeijingCase(t)
	res, latest, store := runAndLatest(t, c)
	if !res.Passed || res.Status != work.StatusSucceeded || latest.Verdict != outcome.Satisfied {
		t.Fatalf("scenario failed: passed=%v status=%s verdict=%s failures=%v reason=%q",
			res.Passed, res.Status, latest.Verdict, res.Failures, res.Reason)
	}
	// 1. Both raw signals (application + gateway) correlated to the single Work and remain auditable.
	events, err := store.ListEvents(context.Background(), cpsql.EventFilter{TenantID: c.Tenant, WorkID: res.WorkID})
	if err != nil || len(events) != 2 {
		t.Fatalf("expected 2 raw inbox signals linked to Work %s, got %+v %v", res.WorkID, events, err)
	}
	sources := map[string]string{}
	for _, e := range events {
		sources[e.Envelope.Source] = e.Envelope.ID
	}
	if sources["alertmanager"] != "app-alert-bj-01" || sources["gateway-monitor"] != "gw-alert-bj-02" {
		t.Fatalf("raw signal provenance lost: %v", sources)
	}
	// 2. Both branches cited trace://otel/ranking-rpc-bj#1 (same IndependenceGroup) plus a temporal correlation change.
	//    Same-source observation counts once (IndependentSupportCount == 1) and never auto-promotes to CONFIRMED.
	hyps, err := store.ListHypotheses(context.Background(), c.Tenant, res.WorkID)
	if err != nil || len(hyps) != 1 {
		t.Fatalf("hypotheses: %+v %v", hyps, err)
	}
	if hyps[0].Decision == nil || hyps[0].Decision.IndependentSupportCount != 1 ||
		hyps[0].Decision.Verdict != evidence.DecisionProbable {
		t.Fatalf("expected deduplicated PROBABLE decision (not CONFIRMED), got %+v", hyps[0].Decision)
	}
	// 3 & 4. Lost receipt after rollback dispatch reconciled via read-only Inspect without a second external write.
	if res.Dispatches["deployment.rollback"] != 1 || res.Dispatches["traffic.shift"] != 0 {
		t.Fatalf("expected exactly 1 rollback dispatch and 0 traffic shifts, got %v", res.Dispatches)
	}
	// 5. Regional ingress metrics verified for both Beijing recovery and Shanghai non-regression while RCA remains open.
	for _, id := range []string{"bj_ingress_ratio", "bj_p99", "bj_effective_qps", "sh_no_secondary_impact"} {
		if obj := objective(t, latest, id); obj.Verdict != outcome.Satisfied {
			t.Fatalf("objective %s not satisfied: %+v", id, obj)
		}
	}
	if res.RootCause != "" || (res.Report != nil && res.Report.RootCause != nil) {
		t.Fatalf("expected root_cause to remain open (unconfirmed) until causal reproduction, got %q", res.RootCause)
	}
}

func TestSearchBeijingSurvivesBranchTimeoutAndPreservesContestedDispute(t *testing.T) {
	t.Run("one_branch_timeout_preserves_other_branch", func(t *testing.T) {
		c := searchBeijingCase(t)
		// infra_dependency exceeds its 3m assignment budget and is cancelled; app_version still drives mitigation.
		c.Runs[1].Duration = cpkit.Duration(10 * time.Minute)
		res, latest, store := runAndLatest(t, c)
		if !res.Passed || res.Status != work.StatusSucceeded || latest.Verdict != outcome.Satisfied {
			t.Fatalf("branch timeout should still recover via surviving required branch: status=%s failures=%v", res.Status, res.Failures)
		}
		fs, err := store.ListFindings(context.Background(), c.Tenant, res.WorkID, 20)
		if err != nil || len(fs) != 1 || fs[0].Role != "app_version" {
			t.Fatalf("expected surviving app_version finding, got %+v %v", fs, err)
		}
	})

	t.Run("opposite_conclusions_remain_contested", func(t *testing.T) {
		c := searchBeijingCase(t)
		c.Evidence = append(c.Evidence, Evidence{
			At:                cpkit.Duration(20 * time.Second),
			SourceType:        "metric",
			SourceRef:         "obs://prom/v2.3.9-canary-compare",
			TrustTier:         "T2",
			Quality:           "valid",
			Relation:          "refutes",
			Kind:              "observation",
			IndependenceGroup: "prom|canary-compare|window1",
			Summary:           "v2.3.9 canary shard in Beijing showed identical ranking-rpc queueing",
		})
		c.Runs[1].Result = json.RawMessage(`{
			"answer": "Canary shard on v2.3.9 shows identical queueing, challenging the version-regression hypothesis.",
			"loop": {"cost_usd": 0.03},
			"hypotheses": [{
				"statement": "v2.4.0 timeout configuration regression increased ranking-rpc tail latency",
				"category": "root_cause",
				"status": "REFUTED",
				"refutes": ["obs://prom/v2.3.9-canary-compare"]
			}]
		}`)
		res, _, store := runAndLatest(t, c)
		if !res.Passed || res.Status != work.StatusSucceeded {
			t.Fatalf("mitigation recovery failed: status=%s failures=%v", res.Status, res.Failures)
		}
		hyps, err := store.ListHypotheses(context.Background(), c.Tenant, res.WorkID)
		if err != nil || len(hyps) != 1 || hyps[0].Decision == nil {
			t.Fatalf("hypotheses: %+v %v", hyps, err)
		}
		if hyps[0].Decision.Verdict != evidence.DecisionContested || hyps[0].Status != evidence.HypChallenged {
			t.Fatalf("opposite branch evidence must remain CONTESTED/CHALLENGED, got verdict=%s status=%s",
				hyps[0].Decision.Verdict, hyps[0].Status)
		}
	})
}
