package outsum

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestDetectUnwrapsEnvelopes(t *testing.T) {
	cases := []struct {
		raw, ct, body string
	}{
		{`{"a":1}`, TypeJSON, `{"a":1}`},
		{`plain text`, TypeText, `plain text`},
		{`"line1\nline2"`, TypeText, "line1\nline2"},
		{`"[1,2]"`, TypeJSON, `[1,2]`},
		{`{"content":[{"type":"text","text":"a"},{"type":"image"},{"type":"text","text":"b"}]}`, TypeText, "a\nb"},
		{`{"content":[{"type":"text","text":"{\"x\":true}"}]}`, TypeJSON, `{"x":true}`},
	}
	for _, c := range cases {
		ct, body := Detect([]byte(c.raw))
		if ct != c.ct || string(body) != c.body {
			t.Errorf("Detect(%s) = %s %q, want %s %q", c.raw, ct, body, c.ct, c.body)
		}
	}
}

func TestTextSummary(t *testing.T) {
	var b strings.Builder
	for i := range 40 {
		lvl := "INFO"
		if i%4 == 0 {
			lvl = "ERROR"
		}
		fmt.Fprintf(&b, "2026-11-07T09:%02d:00Z %s request %d failed id=%x\n", i, lvl, i, 1000+i)
	}
	ct, sum := Default().Summarize([]byte(b.String()))
	if ct != TypeText || sum["summarizer"] != "text" || sum["lines"] != 40 {
		t.Fatalf("summary %v", sum)
	}
	levels := sum["levels"].(map[string]int)
	if levels["error"] != 10 || levels["info"] != 30 {
		t.Fatalf("levels %v", levels)
	}
	tr := sum["time_range"].(map[string]string)
	if tr["first"] != "2026-11-07T09:00:00Z" || tr["last"] != "2026-11-07T09:39:00Z" {
		t.Fatalf("time range %v", tr)
	}
	if len(sum["head"].([]string)) != 8 || len(sum["tail"].([]string)) != 8 {
		t.Fatal("head/tail")
	}
	freq := sum["frequent"].([]map[string]any)
	if len(freq) == 0 || freq[0]["count"].(int) != 30 {
		t.Fatalf("frequent %v", freq)
	}
}

func TestJSONSummary(t *testing.T) {
	var items []map[string]any
	for i := range 50 {
		items = append(items, map[string]any{"pod": fmt.Sprintf("p-%d", i), "restarts": i, "ts": fmt.Sprintf("2026-11-07T10:%02d:00Z", i)})
	}
	raw, _ := json.Marshal(map[string]any{"items": items, "kind": "List"})
	ct, sum := Default().Summarize(raw)
	if ct != TypeJSON || sum["summarizer"] != "json" || sum["type"] != "object{2}" {
		t.Fatalf("summary %v", sum)
	}
	nested := sum["nested"].(map[string]any)["items"].(map[string]any)
	if nested["length"] != 50 {
		t.Fatalf("nested %v", nested)
	}
	stats := nested["numeric"].(map[string]any)["restarts"].(map[string]any)
	if stats["min"] != 0.0 || stats["max"] != 49.0 || stats["avg"] != 24.5 {
		t.Fatalf("stats %v", stats)
	}
	if _, ok := nested["time_fields"].(map[string]any)["ts"]; !ok {
		t.Fatal("time field not detected")
	}
}

func TestSummaryIsBounded(t *testing.T) {
	var b strings.Builder
	for i := range 2000 {
		fmt.Fprintf(&b, "%s unique-%d\n", strings.Repeat("x", 290), i)
	}
	_, sum := Default().Summarize([]byte(b.String()))
	out, _ := json.Marshal(sum)
	if len(out) > MaxSummaryBytes {
		t.Fatalf("summary is %d bytes", len(out))
	}
}

func TestParseStamp(t *testing.T) {
	for _, l := range []string{"2026-11-07 09:00:00 boot", "x 2026-11-07T09:00:00.123+08:00 y", "2026-11-07T09:00:00"} {
		if _, ok := ParseStamp(l); !ok {
			t.Errorf("ParseStamp(%q) failed", l)
		}
	}
	if _, ok := ParseStamp("no time here"); ok {
		t.Error("false positive")
	}
}

func TestDrainPreservesSingleRootCauseSignalAmidNoise(t *testing.T) {
	var b strings.Builder
	for i := 1; i <= 200; i++ {
		if i == 103 {
			// Single fatal root-cause signal buried deep in the middle (outside head 8 / tail 8).
			fmt.Fprintf(&b, "2026-12-13T10:01:43Z FATAL cudaMemAlloc failed: XID 79 GPU-9988aabb fallen off the bus\n")
			continue
		}
		fmt.Fprintf(&b, "2026-12-13T10:00:%02dZ INFO healthcheck ok conn=%d latency_ms=%d\n", i%60, i, 2+(i%3))
	}
	// Wrap inside an MCP tool envelope to verify native & MCP share the Drain path.
	mcpPayload, _ := json.Marshal(map[string]any{
		"content": []map[string]string{{"type": "text", "text": b.String()}},
	})
	ct, sum := Default().Summarize(mcpPayload)
	if ct != TypeText || sum["lines"] != 200 {
		t.Fatalf("unexpected summary: ct=%s sum=%v", ct, sum)
	}
	frames, ok := sum["key_frames"].([]map[string]any)
	if !ok || len(frames) == 0 {
		t.Fatalf("expected key_frames with buried root-cause signal, got %v", sum["key_frames"])
	}
	top := frames[0]
	if top["first_line"] != 103 || !strings.Contains(top["sample"].(string), "XID 79") {
		t.Fatalf("expected line 103 XID 79 root-cause signal at top of key_frames, got %+v", top)
	}
}

func TestTimeSeriesAnomalyWindowGapsAndZeroVarianceGuard(t *testing.T) {
	// 1. Zero baseline variance -> must mark insufficient_baseline=zero_baseline_variance and NEVER output peak_z.
	var zeroVarValues [][]any
	t0 := 1700000000.0
	for i := 0; i < 12; i++ {
		val := "0.20"
		if i >= 8 {
			val = "1.85"
		}
		zeroVarValues = append(zeroVarValues, []any{t0 + float64(i*60), val})
	}
	promZeroVar, _ := json.Marshal(map[string]any{
		"status": "success",
		"data": map[string]any{
			"resultType": "matrix",
			"result": []any{
				map[string]any{"metric": map[string]string{"service": "chat-east"}, "values": zeroVarValues},
			},
		},
	})
	_, sumZero := Default().Summarize(promZeroVar)
	tsZero := sumZero["time_series"].(map[string]any)["series"].([]map[string]any)[0]
	if tsZero["insufficient_baseline"] != "zero_baseline_variance" {
		t.Fatalf("expected zero_baseline_variance guard, got %+v", tsZero)
	}
	cwZero := tsZero["change_window"].(map[string]any)
	if _, hasFakeZ := cwZero["peak_z"]; hasFakeZ {
		t.Fatalf("zero baseline variance must never fabricate peak_z: %+v", cwZero)
	}

	// 2. Non-zero variance with a sampling gap and a clear anomaly spike.
	var normalAndSpike [][]any
	baseVals := []float64{0.20, 0.22, 0.19, 0.21, 0.23, 0.18, 0.20, 0.22}
	ts := t0
	for idx, v := range baseVals {
		if idx == 4 {
			ts += 600 // 10-minute telemetry outage (median step is 60s)
		} else if idx > 0 {
			ts += 60
		}
		normalAndSpike = append(normalAndSpike, []any{ts, fmt.Sprintf("%.2f", v)})
	}
	for _, v := range []float64{1.40, 1.65, 1.55, 0.21} {
		ts += 60
		normalAndSpike = append(normalAndSpike, []any{ts, fmt.Sprintf("%.2f", v)})
	}
	promSpike, _ := json.Marshal(map[string]any{
		"status": "success",
		"data": map[string]any{
			"resultType": "matrix",
			"result": []any{
				map[string]any{"metric": map[string]string{"service": "search-bj"}, "values": normalAndSpike},
			},
		},
	})
	_, sumSpike := Default().Summarize(promSpike)
	tsSpike := sumSpike["time_series"].(map[string]any)["series"].([]map[string]any)[0]
	gaps, ok := tsSpike["missing_gaps"].([]map[string]any)
	if !ok || len(gaps) != 1 || gaps[0]["seconds"].(float64) != 600 {
		t.Fatalf("expected 600s missing gap marker, got %+v", tsSpike["missing_gaps"])
	}
	cw, ok := tsSpike["change_window"].(map[string]any)
	if !ok || cw["points"].(int) != 3 || cw["peak_value"].(float64) != 1.65 {
		t.Fatalf("expected 3-point anomaly change window peaking at 1.65, got %+v", cw)
	}
}
