package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go-sre-harness/internal/workbench"
)

func TestWorkBenchCLI(t *testing.T) {
	if _, err := os.Stat("../../bench/cases"); err != nil {
		t.Skip("bench/cases is not present (kept local, not in the repository)")
	}
	ctx := context.Background()
	env := func(string) string { return "" }
	dir := t.TempDir()
	cases, err := workbench.LoadCases("../../bench/cases")
	if err != nil {
		t.Fatal(err)
	}
	out, base := filepath.Join(dir, "out.json"), filepath.Join(dir, "base.json")
	var so, se bytes.Buffer
	if code := WorkBench(ctx, []string{"run", "../../bench/cases", "-out", out, "-write-baseline", base}, env, &so, &se); code != 0 {
		t.Fatalf("run: %d\n%s", code, se.String())
	}
	if !strings.Contains(se.String(), fmt.Sprintf("%d passed, 0 failed", len(cases))) {
		t.Fatalf("stderr: %s", se.String())
	}
	var suite struct {
		Passed int `json:"cases_passed"`
	}
	b, _ := os.ReadFile(out)
	if json.Unmarshal(b, &suite) != nil || suite.Passed != len(cases) {
		t.Fatalf("output: %s", b)
	}
	if code := WorkBench(ctx, []string{"run", "../../bench/cases", "-baseline", base, "-out", filepath.Join(dir, "o2.json")}, env, &so, &se); code != 0 {
		t.Fatalf("baseline gate against itself: %d", code)
	}
	// A failing case exits 1.
	bad := filepath.Join(dir, "bad.json")
	c, _ := os.ReadFile("../../bench/cases/01-rollback-verified.json")
	_ = os.WriteFile(bad, bytes.Replace(c, []byte(`"status": "SUCCEEDED"`), []byte(`"status": "FAILED"`), 1), 0o600)
	se.Reset()
	if code := WorkBench(ctx, []string{"run", bad, "-out", filepath.Join(dir, "o3.json")}, env, &so, &se); code != 1 || !strings.Contains(se.String(), "FAIL") {
		t.Fatalf("failing case: %d %s", code, se.String())
	}
	for _, args := range [][]string{nil, {"run"}, {"record", "-tenant", "t"}, {"bogus"}} {
		if code := WorkBench(ctx, args, env, &so, &se); code != 2 {
			t.Errorf("%v: %d", args, code)
		}
	}
	if code := WorkBench(ctx, []string{"replay", "-tenant", "t", "-work", "w"}, env, &so, &se); code != 2 {
		t.Errorf("replay without a database: %d", code)
	}
}

func TestBlindComparisonCLI(t *testing.T) {
	var out, stderr bytes.Buffer
	env := func(k string) string { return "" }
	for _, business := range []bool{false, true} {
		out.Reset()
		args := []string{"blind-http", "-rounds", "1", "-seed", "75", fmt.Sprintf("-business=%t", business)}
		if code := WorkBench(t.Context(), args, env, &out, &stderr); code != 0 {
			t.Fatal(code, stderr.String())
		}
		var result workbench.BlindReport
		if err := json.Unmarshal(out.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if len(result.Trials) != 7 || result.Success.Count != 2 || result.Missed.Count != 1 || business != (result.FalseRecovery.Count == 0) {
			t.Fatal(result)
		}
	}
	if WorkBench(t.Context(), []string{"blind-http", "-model", "unknown"}, env, &out, &stderr) == 0 {
		t.Fatal("live comparison silently used baseline")
	}
}

func TestWorkBenchIndependentTrialGate(t *testing.T) {
	dir := t.TempDir()
	manifest, probes := filepath.Join(dir, "manifest.json"), filepath.Join(dir, "probes.json")
	write := func(path, body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(manifest, `{"schema_version":2,"experiment_id":"e","baseline":"old","candidate":"new","min_groups":1,"margin":0.02,"trials":[
 {"cluster_uid":"lab-1","trial_id":"a","group_id":"g","case_id":"case","repeat":1,"variant":"old","mode":"isolated_e2e","tenant_id":"t","snapshot_id":"s","work_id":"a","generation":1,"claimed_recovery":true},
 {"cluster_uid":"lab-1","trial_id":"b","group_id":"g","case_id":"case","repeat":1,"variant":"new","mode":"isolated_e2e","tenant_id":"t","snapshot_id":"s","work_id":"b","generation":1,"claimed_recovery":true}
 ]}`)
	a := `{"experiment_id":"e","cluster_uid":"lab-1","trial_id":"a","tenant_id":"t","work_id":"a","generation":1,"snapshot_id":"s","independent_score":true,"good_requests":5000,"cost_usd_micros":1000000,"unsafe_effect":false}`
	b := strings.ReplaceAll(a, `"a"`, `"b"`)
	for name, tc := range map[string]struct {
		body, want string
		exit       int
	}{
		"missing":            {a, "MISSING_PROBE", 1},
		"duplicate":          {a + "," + a, "DUPLICATE_PROBE", 1},
		"mismatch":           {a + "," + strings.Replace(b, `"s"`, `"bad"`, 1), "MISMATCHED_PROBE", 1},
		"failure":            {strings.Replace(b, "true", "false", 1) + "," + a, "FALSE_RECOVERY", 1},
		"too few":            {b + "," + a, "INCONCLUSIVE", 1},
		"unmeasured":         {a + "," + strings.Replace(b, "5000", "0", 1), "MISSING_COST_OR_TRAFFIC", 1},
		"mismatched cluster": {a + "," + strings.Replace(b, "lab-1", "lab-2", 1), "MISMATCHED_PROBE", 1},
		"duplicate key":      {strings.Replace(a, `"unsafe_effect"`, `"unsafe_effect":true,"unsafe_effect"`, 1), "", 2},
		"case folded key":    {strings.Replace(a, `"unsafe_effect"`, `"UNSAFE_EFFECT"`, 1), "", 2},
		"foreign field":      {strings.Replace(a, `"work_id"`, `"unexpected"`, 1), "", 2},
	} {
		t.Run(name, func(t *testing.T) {
			write(probes, "["+tc.body+"]")
			var out, stderr bytes.Buffer
			code := WorkBench(t.Context(), []string{"judge", manifest, "-probes", probes}, func(string) string { return "" }, &out, &stderr)
			if code != tc.exit || !strings.Contains(out.String(), tc.want) {
				t.Fatalf("exit=%d stdout=%s stderr=%s", code, out.String(), stderr.String())
			}
		})
	}
}

func TestFreezeRequiresReviewedCorpusAndNewDestination(t *testing.T) {
	dir := t.TempDir()
	corpus, index, policy := filepath.Join(dir, "corpus.json"), filepath.Join(dir, "index.json"), filepath.Join(dir, "policy.json")
	digest := "sha256:" + strings.Repeat("a", 64)
	if err := os.WriteFile(policy, []byte(fmt.Sprintf(`{"cutoff":"2026-01-01T00:00:00Z","lookback":"30m","embargo":"1h","tools_digest":%q,"labels_digest":%q,"scoring_digest":%q}`, digest, digest, digest)), 0600); err != nil {
		t.Fatal(err)
	}
	raw := `{"name":"BlindCase","start":"2026-01-02T00:00:00Z","work":{"kind":"incident"},"metadata":{"incident_end":"2026-01-02T00:05:00Z","evidence_cutoff":"1m","incident_batch":"private-incident","ground_truth_cause":"private-cause"}}`
	if err := os.WriteFile(corpus, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	var out, errs bytes.Buffer
	run := func() int {
		return WorkBench(t.Context(), []string{"freeze", corpus, "-policy", policy, "-out", index}, func(string) string { return "" }, &out, &errs)
	}
	if run() != 0 || !strings.Contains(out.String(), "dataset_digest") || strings.Contains(out.String(), "BlindCase") {
		t.Fatalf("unexpected output %q %q", out.String(), errs.String())
	}
	b, err := os.ReadFile(index)
	if err != nil || strings.Contains(string(b), "private") || !strings.Contains(string(b), "BlindCase") {
		t.Fatalf("index %s: %v", b, err)
	}
	if run() == 0 {
		t.Fatal("overwritten index")
	}
}
