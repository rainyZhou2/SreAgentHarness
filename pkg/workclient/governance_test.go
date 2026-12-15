package workclient

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func jsonHTTPResp(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestGovernanceClientEndpoints(t *testing.T) {
	var seenPaths []string
	client := New("http://harness.test", "tok-1")
	client.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		seenPaths = append(seenPaths, r.Method+" "+r.URL.RequestURI())
		switch {
		case r.URL.Path == "/api/actions/act-1/approval-card":
			return jsonHTTPResp(http.StatusOK, `{
				"action_id":"act-1",
				"work_id":"work-1",
				"generation":1,
				"action_name":"deployment.rollback",
				"target_ref":"deployment://prod/search",
				"target_version":"12",
				"intent_hash":"sha256:intent-1",
				"risk":"R2",
				"verification_window":"2m",
				"stable_for":"3m",
				"preview":{
					"provenance":"server_dry_run",
					"diffs":[{"field":"spec.template.spec.containers[0].image","before":"search:v2.4.0","after":"search:v2.3.9"}],
					"estimated_impact":"roll back 6 pods",
					"rollback_prerequisite":"revision 11 available"
				}
			}`), nil
		case r.URL.Path == "/api/runbooks":
			return jsonHTTPResp(http.StatusOK, `{
				"items":[{"id":"search.rollback","version":2,"tenant_id":"t1","status":"ACTIVE","redacted":true,"fault_fingerprints":["fp:ranking_timeout"]}]
			}`), nil
		case r.URL.Path == "/api/works/work-1/experience":
			return jsonHTTPResp(http.StatusOK, `{
				"work_id":"work-1",
				"status":"SUCCEEDED",
				"attribution":{
					"change_effect":"APPLIED",
					"user_recovery":"RECOVERED",
					"root_cause":"PROBABLE",
					"actions":[{"action_id":"act-1","action_name":"deployment.rollback","target":"deployment://prod/search","change_effect":"APPLIED","contribution":"BENEFICIAL"}]
				}
			}`), nil
		case r.URL.Path == "/api/incident-metrics":
			return jsonHTTPResp(http.StatusOK, `{
				"scope":"all",
				"report":{
					"incidents":4,
					"recommendations":[],
					"invalidated_recommendations":[{
						"template":"inference-latency",
						"template_version":2,
						"subjects":["service://prod/chat"],
						"action":"serving.scale_prefill",
						"version":"v1",
						"target":"deployment://prod/chat-prefill",
						"prior_verified":3,
						"source_work_ids":["w1","w2","w3"],
						"overturned_by_work_ids":["w2"],
						"reasons":["new_evidence_invalidated_review"]
					}]
				}
			}`), nil
		default:
			return jsonHTTPResp(http.StatusNotFound, `{"error":"not_found"}`), nil
		}
	})}

	ctx := context.Background()
	card, err := client.ApprovalCard(ctx, "act-1")
	if err != nil {
		t.Fatalf("ApprovalCard: %v", err)
	}
	if card.IntentHash != "sha256:intent-1" || card.Preview == nil || card.Preview.Provenance != "server_dry_run" ||
		len(card.Preview.Diffs) != 1 || card.Preview.Diffs[0].After != "search:v2.3.9" {
		t.Fatalf("unexpected approval card: %+v", card)
	}

	rbs, err := client.RecallRunbooks(ctx, RunbookFilter{
		Subject:     "service://prod/search",
		Environment: "prod",
		Fingerprint: "fp:ranking_timeout",
		Versions:    map[string]string{"kubernetes": "1.30.1"},
		RecallOnly:  true,
	})
	if err != nil || len(rbs) != 1 || rbs[0].ID != "search.rollback" {
		t.Fatalf("RecallRunbooks: %+v %v", rbs, err)
	}

	exp, err := client.Experience(ctx, "work-1")
	if err != nil || exp.Attribution == nil || len(exp.Attribution.Actions) != 1 || exp.Attribution.Actions[0].Contribution != "BENEFICIAL" {
		t.Fatalf("Experience: %+v %v", exp, err)
	}

	metrics, err := client.IncidentMetrics(ctx, "ai_infra", "service://prod/chat", time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	if err != nil || len(metrics.Report.Invalidated) != 1 || metrics.Report.Invalidated[0].Action != "serving.scale_prefill" {
		t.Fatalf("IncidentMetrics: %+v %v", metrics, err)
	}
	if len(seenPaths) != 4 || !strings.Contains(seenPaths[1], "recall=true") || !strings.Contains(seenPaths[1], "version=kubernetes%3D1.30.1") {
		t.Fatalf("unexpected wire paths: %v", seenPaths)
	}
}
