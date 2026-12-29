package kernel

import (
	"encoding/json"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"testing"
)

func TestEvidenceProgressMergesWindowsAndSources(t *testing.T) {
	metric := func(seq int64, start, end string) domain.Observation {
		return domain.Observation{StepSeq: seq, Tool: "metrics.read", Outcome: "ok", Content: json.RawMessage(`{"cluster":"a","target_uid":"u","metric":"latency","unit":"ms","aggregation":"p95","dimensions":{},"start":"2026-01-01T00:` + start + `:00Z","end":"2026-01-01T00:` + end + `:00Z","value":12,"complete":true}`)}
	}
	prev := domain.EvidenceProgress{Step: 3, Streak: 3}
	os := []domain.Observation{
		metric(1, "00", "05"), {StepSeq: 2, Tool: "logs", Outcome: "ok", Content: json.RawMessage(`{"source_ref":"trace:1","subjects":["a","b"],"text":"first"}`)},
		metric(4, "03", "08"), metric(4, "06", "12"), {StepSeq: 5, Tool: "alerts", Outcome: "ok", Content: json.RawMessage(`{"source_ref":"trace:1","subjects":["b"],"text":"paraphrase","conflict":true}`)},
	}
	p := measureProgress(os, prev, 6)
	if p.CoverageDeltaMS != 420000 || len(p.NewEvidenceIDs) != 0 || len(p.Contradictions) != 1 || len(p.NarrowedSubjects) != 1 || p.NarrowedSubjects[0] != "b" {
		t.Fatal(p)
	}
	p.finish(prev, nil, nil, nil)
	if p.Streak != 0 || p.ShadowAction != "" {
		t.Fatal(p)
	}
	os = append(os, metric(7, "02", "03"), domain.Observation{StepSeq: 8, Outcome: "error", Tool: "logs", Content: json.RawMessage(`{"message":"timeout"}`)})
	p.Streak = 3
	next := measureProgress(os, p.EvidenceProgress, 9)
	next.finish(p.EvidenceProgress, nil, nil, nil)
	if next.CoverageDeltaMS != 0 || next.Streak != 4 || next.ShadowAction != "replan" || len(next.Contradictions) > 0 || len(next.OpenConflicts) != 1 {
		t.Fatal(next)
	}
	cost := int64(10)
	next.finish(p.EvidenceProgress, []cognitive.LedgerEntry{{ID: "h", Status: "UNVERIFIED"}}, []domain.Hypothesis{{ID: "h", Status: "REFUTED"}}, &cost)
	if next.Streak != 0 || len(next.ResolvedHypotheses) != 1 {
		t.Fatal(next)
	}
}
func TestCallFingerprintBoundToScope(t *testing.T) {
	l := domain.Lease{TenantID: "t", RunID: "r", GoalRef: "goal-1", Subject: "s"}
	sig := func(l domain.Lease, v string) string {
		return scopedCallKey(l, "probe", v, json.RawMessage(`{"id":1}`))
	}
	first := sig(l, "v1")
	if first == sig(l, "v2") {
		t.Fatal("version missing")
	}
	for _, s := range []string{"tenant", "goal", "subject"} {
		alt := l
		switch s {
		case "tenant":
			alt.TenantID = "u"
		case "goal":
			alt.GoalRef = "goal-2"
		case "subject":
			alt.Subject = "admin"
		}
		if sig(alt, "v1") == first {
			t.Error(s)
		}
	}
}
