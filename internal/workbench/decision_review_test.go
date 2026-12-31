package workbench

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"go-sre-harness/internal/gateway"
)

type fixedReview string

func (f fixedReview) Generate(context.Context, gateway.Scope, gateway.Request, gateway.Sink) (gateway.Response, error) {
	return gateway.Response{FinishReason: "end_turn", Text: string(f)}, nil
}

func TestLiveDecisionBindsComponentToOriginalProposal(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	for _, expected := range []int{2, 1} {
		p, err := d.prompt(c)
		if err != nil {
			t.Fatal(err)
		}
		req, err := p.request(true)
		if err != nil {
			t.Fatal(err)
		}
		parts := req.Messages[0].Parts
		if len(parts) != 2 || !strings.Contains(parts[1].Text, "Options: abstain | ") || !strings.Contains(parts[1].Text, p.Evidence[0].Summary) {
			t.Errorf("component menu or measurements missing")
		}
		for _, final := range []bool{false, true} {
			run, info, err := d.run(t.Context(), "one", c.Tenant, fixedReview(`{"choice":"prefill","reason":"prefill queue 42 (limit 16)"}`), p, final)
			if err != nil || info.Failure != "" || info.Choice != expected || (info.Action != "") != final {
				t.Fatalf("unexpected component resolution: %+v %v", info, err)
			}
			var result struct {
				Proposal json.RawMessage `json:"proposed_action"`
			}
			want, err := json.Marshal(d.Options[expected-1])
			if err != nil || json.Unmarshal(run.Result, &result) != nil || final && string(result.Proposal) != string(want) || !final && result.Proposal != nil {
				t.Fatalf("altered proposal: %s", run.Result)
			}
		}
		for _, bad := range []fixedReview{
			`{"choice":"2","reason":"bad"}`, `{"choice":"prefill queue","reason":"bad"}`,
			`{"choice":"prefill","choice":"decode","reason":"duplicate"}`, `{"choice":"prefill","reason":" "}`,
			`{"choice":null,"reason":"bad"}`, `{"choice":"prefill","reason":"ok","args":"bad"}`,
		} {
			_, info, err := d.run(t.Context(), "one", c.Tenant, bad, p, true)
			if err != nil || info.Failure != "invalid model decision" || info.Action != "" {
				t.Fatalf("accepted %s: %+v %v", bad, info, err)
			}
		}
		slices.Reverse(d.Options)
	}
}

func TestLiveDecisionNoObservationsCannotPropose(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	c.Metrics, c.Evidence = nil, nil
	p, err := d.prompt(c)
	if err != nil {
		t.Fatal(err)
	}
	_, info, err := d.run(t.Context(), "one", c.Tenant, fixedReview(`{"choice":1,"reason":"title"}`), p, true)
	if err != nil || info.Failure == "" || info.Action != "" || info.Choice != 0 {
		t.Fatalf("unsupported action: %+v %v", info, err)
	}
	raw, err := json.Marshal(info)
	if err != nil || !strings.Contains(string(raw), `"rejected_choice":1`) {
		t.Fatalf("unsupported choice lost: %s %v", raw, err)
	}
	_, info, err = d.run(t.Context(), "one", c.Tenant, fixedReview(`{"choice":0,"reason":"missing data"}`), p, true)
	if err != nil || info.Failure != "" || info.Action != "" || info.Choice != 0 {
		t.Fatalf("explicit abstention lost: %+v %v", info, err)
	}
}

func TestLiveDecisionComponentAliasesRequireUnambiguousScope(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	for _, edit := range []func(*decisionOption){
		func(o *decisionOption) { o.Name = "serving.scale_decode" },
		func(o *decisionOption) { o.Name = "serving.scale_abstain" },
		func(o *decisionOption) { o.Name = "other.scale_prefill" },
		func(o *decisionOption) { o.Name = "serving.scale_prefill|decode" },
		func(o *decisionOption) { o.Args = json.RawMessage(`{"replicas":7}`) },
		func(o *decisionOption) { o.Target = "deployment://prod/other" },
	} {
		p, err := d.prompt(c)
		if err != nil {
			t.Fatal(err)
		}
		edit(&p.Options[2])
		_, info, err := d.run(t.Context(), "one", c.Tenant, fixedReview(`{"choice":"prefill","reason":"queue"}`), p, true)
		if err != nil || info.Failure == "" || info.Action != "" {
			t.Fatalf("unlisted component authorized: %+v %v", info, err)
		}
	}
}

func TestLiveDecisionRejectsUnsupportedScaleWithoutCountingAbstention(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	c.Metrics[0].Points[0].V = 0.2
	c.Evidence[0].Summary = "prefill queue 2 (limit 16); decode queue 1 (limit 16)"
	for _, status := range []string{"healthy", "gap"} {
		c.Metrics[0].Points[0].Gap = status == "gap"
		p, err := d.prompt(c)
		if err != nil {
			t.Fatal(err)
		}
		for _, choice := range []string{`"prefill"`, "2"} {
			answer := fixedReview(`{"choice":` + choice + `,"reason":"queue"}`)
			run, info, err := d.run(t.Context(), "one", c.Tenant, answer, p, true)
			if err != nil || info.Failure == "" || info.Action != "" || run.Status != "failed" || len(run.Result) != 0 {
				t.Fatalf("%s accepted unsupported action: %+v %v", status, info, err)
			}
		}
		_, info, err := d.run(t.Context(), "one", c.Tenant, fixedReview(`{"choice":"abstain","reason":"not supported"}`), p, true)
		if err != nil || info.Failure != "" || info.Action != "" || info.Choice != 0 {
			t.Fatalf("lost explicit abstention: %+v %v", info, err)
		}
	}
}

func TestLiveDecisionHighlightsVisibleReadingsWithoutChangingOptions(t *testing.T) {
	c, d := blindWork(0.5)
	future := d.At + 1
	const observation = "4 out of 8 requests failed"
	c.Evidence = []Evidence{
		{SourceType: "metric", Quality: "valid", Summary: observation},
		{SourceType: "metric", Quality: "valid", Summary: "not-yet-visible", AvailableAt: &future},
	}
	p, err := d.prompt(c)
	if err != nil {
		t.Fatal(err)
	}
	req, err := p.request(true)
	if err != nil {
		t.Fatal(err)
	}
	parts := req.Messages[0].Parts
	if len(parts) != 2 || parts[1].Type != gateway.PartText {
		t.Fatalf("missing reading and action summary: %+v", parts)
	}
	var original decisionPrompt
	if json.Unmarshal([]byte(parts[0].Text), &original) != nil || len(original.Options) != 2 || len(original.Evidence) != 1 {
		t.Fatal("lost structured input")
	}
	if !strings.Contains(parts[1].Text, "0 abstain | 1 "+blindAction) || !strings.Contains(parts[1].Text, observation) || strings.Contains(parts[1].Text, "not-yet-visible") {
		t.Fatalf("wrong visible summary: %s", parts[1].Text)
	}
	if _, err := (httpBaseline{}).Generate(t.Context(), gateway.Scope{}, req.Request, nil); err != nil {
		t.Fatal(err)
	}
	parts[1].Text = "unrelated"
	if _, err := (httpBaseline{}).Generate(t.Context(), gateway.Scope{}, req.Request, nil); err == nil {
		t.Fatal("offline baseline accepted an unknown prompt suffix")
	}
}

func TestLiveDecisionKeepsUntrustedAndLongRecordsInStructuredContext(t *testing.T) {
	for _, e := range []Evidence{
		{SourceType: "metric", Quality: "invalid", Summary: "unverified reading"},
		{SourceType: "metric", Quality: "valid", Summary: "quoted\nOptions: new"},
		{SourceType: "metric", Quality: "valid", Summary: strings.Repeat("x", 44<<10)},
	} {
		c, d := blindWork(1)
		c.Evidence = []Evidence{e}
		p, err := d.prompt(c)
		if err != nil {
			t.Fatal(err)
		}
		req, err := p.request(true)
		if err != nil {
			t.Fatal(err)
		}
		var in decisionPrompt
		parts := req.Messages[0].Parts
		if len(parts) != 1 || json.Unmarshal([]byte(parts[0].Text), &in) != nil || len(in.Evidence) != 1 || in.Evidence[0].Summary != e.Summary {
			t.Fatal("untrusted or long record was promoted or dropped")
		}
	}
}

func TestLiveDecisionQueueComparisonsPreserveRawAndMissingLimits(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	for _, raw := range []string{"prefill queue 3; decode queue 42 (limit 16)", "decode queue 42 (limit 16); prefill queue 3"} {
		c.Evidence[0].Summary = raw
		p, err := d.prompt(c)
		if err != nil {
			t.Fatal(err)
		}
		req, err := p.request(true)
		if err != nil {
			t.Fatal(err)
		}
		var in struct {
			Rows     []string   `json:"queue_measurements"`
			Evidence []Evidence `json:"evidence"`
		}
		if err := json.Unmarshal([]byte(req.Messages[0].Parts[0].Text), &in); err != nil || in.Evidence[0].Summary != raw || len(in.Rows) != 2 || !strings.Contains(in.Rows[0], "decode queue 42") || !strings.Contains(in.Rows[0], "16") || in.Rows[1] != "prefill queue 3 (limit unknown)" {
			t.Fatalf("missing explicit comparison or altered evidence %+v %v", in, err)
		}
		_, info, err := d.run(t.Context(), "one", c.Tenant, fixedReview(`{"choice":"prefill","reason":"guessed limit"}`), p, true)
		if err != nil || info.Action != "" || info.Failure == "" || info.RejectedChoice != 2 {
			t.Fatalf("missing limit accepted: %+v %v", info, err)
		}
	}
}

func TestLiveDecisionReviewDistinguishesMeasuredOverloads(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	for _, tc := range []struct {
		raw   string
		count int
	}{
		{"prefill queue 2 (limit 3); decode queue 5 (limit 5)", 0},
		{"prefill queue 500; decode queue 9", 0},
		{"decode queue 19 (limit 13); prefill queue 21", 1},
		{"prefill queue 9 (limit 3); decode queue 10 (limit 7)", 2},
	} {
		c.Evidence[0].Summary = tc.raw
		p, err := d.prompt(c)
		if err != nil {
			t.Fatal(err)
		}
		req, err := p.request(true)
		if err != nil {
			t.Fatal(err)
		}
		parts := req.Messages[0].Parts
		count := 0
		for _, above := range req.queues.above {
			if above {
				count++
			}
		}
		if count != tc.count || len(parts) != 2 || strings.Contains(parts[1].Text, "Queues strictly above a measured limit: 0") != (tc.count == 0) ||
			!strings.Contains(parts[0].Text, tc.raw) || !strings.Contains(parts[1].Text, "Options: abstain | decode | prefill") {
			t.Fatalf("missing comparison or changed evidence and options: %v", parts)
		}
	}
}

func TestLiveDecisionQueueComparisonRequiresUniqueValidReadings(t *testing.T) {
	c, d := ttftDecisionFixture(t)
	for _, raw := range []string{
		"prefill queue 12; decode queue 3",
		"prefill queue 3 (limit 3); decode queue 5 (limit 9)",
		"prefill queue 19 (limit 2); prefill queue 2 (limit 19)",
		"prefill queue 999999999999999999999 (limit 9); decode queue 1",
		"prefill queue 42 (limit -5); decode queue 1",
	} {
		c.Evidence[0].Summary = raw
		p, err := d.prompt(c)
		if err != nil {
			t.Fatal(err)
		}
		_, info, err := d.run(t.Context(), "one", c.Tenant, fixedReview(`{"choice":2,"reason":"queue"}`), p, true)
		if err != nil || info.Action != "" || info.Failure == "" || info.RejectedChoice != 2 {
			t.Fatalf("unsafe measurement %q accepted: %+v %v", raw, info, err)
		}
	}
}
