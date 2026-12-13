package workapi

import (
	"net/http"
	"testing"
	"time"

	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/work"
)

func TestExperienceReviewAndMetrics(t *testing.T) {
	e := newEnv(t)
	body := map[string]any{"kind": "incident", "goal": map[string]any{"intent": "restore", "subject_refs": []string{"service://prod/test"}}}
	status, res, _ := e.do("POST", "/api/works", "acme", "operator", body, map[string]string{"Idempotency-Key": "new"})
	if status != 201 {
		t.Fatal(status, res)
	}
	id := res["id"].(string)
	url := "/api/works/" + id + "/experience"
	if code, _, _ := e.do("GET", url, "other", "viewer", nil, nil); code != 404 {
		t.Fatal(code)
	}
	ev, _, err := e.store.AddEvidence(t.Context(), evidence.Record{TenantID: "acme", WorkID: id, SourceRef: "review://123", SourceType: evidence.SourceHuman, Quality: evidence.QualityValid})
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range []work.Status{work.StatusActive, work.StatusFailed} {
		w, err := e.store.GetWork(t.Context(), "acme", id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.store.ApplyWork(t.Context(), work.Mutation{TenantID: "acme", WorkID: id, ExpectedVersion: w.Version, Status: &state, ActorType: "system", ActorID: "test", Now: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	code, s, _ := e.do("GET", url, "acme", "viewer", nil, nil)
	if code != 200 {
		t.Fatal(code, s)
	}
	review := map[string]any{"fingerprint": s["fingerprint"], "root_cause_key": evidence.HypothesisKey("decode saturation"), "evidence_id": ev.ID, "gpu": map[string]int{"baseline_usd_micros": 1000000, "actual_usd_micros": 2000000, "window_seconds": 3600}}
	if code, _, _ := e.do("POST", url+"/review", "acme", "operator", review, nil); code != http.StatusForbidden {
		t.Fatal(code)
	}
	for j := 0; j < 2; j++ {
		if code, res, _ := e.do("POST", url+"/review", "acme", "approver", review, nil); code != 200 {
			t.Fatal(code, res)
		}
	}
	review["root_cause_key"] = evidence.HypothesisKey("different")
	if code, _, _ := e.do("POST", url+"/review", "acme", "approver", review, nil); code != 409 {
		t.Fatal(code)
	}
	code, r, _ := e.do("GET", "/api/incident-metrics", "acme", "viewer", nil, nil)
	if code != 200 {
		t.Fatal(code, r)
	}
	report := r["report"].(map[string]any)
	if report["incidents"] != float64(1) || report["gpu_cost_savings_usd"].(map[string]any)["value"] != float64(-1) || report["rca_accuracy"].(map[string]any)["value"] != float64(0) || report["mttr_seconds"].(map[string]any)["value"] != nil {
		t.Fatal(report)
	}
	_, _, err = e.store.AddEvidence(t.Context(), evidence.Record{TenantID: "acme", WorkID: id, SourceRef: "review://retraction", SourceType: evidence.SourceHuman, Quality: evidence.QualityValid, Supersedes: "evidence:" + ev.ID})
	if err != nil {
		t.Fatal(err)
	}
	code, s, _ = e.do("GET", url, "acme", "viewer", nil, nil)
	if code != 200 || s["review_stale"] != true || s["review"] != nil {
		t.Fatal(code, s)
	}
	review["fingerprint"], review["expected_review_seq"] = s["fingerprint"], s["review_seq"]
	if code, _, _ := e.do("POST", url+"/review", "acme", "approver", review, nil); code != 400 {
		t.Fatal(code)
	}
}
