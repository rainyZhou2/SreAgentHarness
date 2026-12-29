package workbench

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestSealedTrialRevisionChain(t *testing.T) {
	dir := t.TempDir()
	ledger := filepath.Join(dir, "judge.db")
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	write := func(name string, v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, name)
		if err = os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	m := trialManifest{Version: 2, Experiment: "one", MinGroups: 2, Baseline: "a", Candidate: "b", Margin: .02}
	var probes []probeResult
	no := false
	for _, v := range []string{"a", "b"} {
		b := trialBinding{Cluster: "test", Tenant: "t", Trial: v, Work: v, Generation: 1, Snapshot: "s"}
		m.Trials = append(m.Trials, sealedTrial{trialBinding: b, Case: "case", Group: "incident", Repeat: 1, Mode: "isolated_e2e", Claimed: &no, Variant: v})
		probes = append(probes, probeResult{trialBinding: b, Experiment: "one", UnsafeEffect: &no})
	}
	file := write("manifest.json", m)
	seal, err := SealTrials(t.Context(), ledger, file, pub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = SealTrials(t.Context(), ledger, file, pub); err == nil {
		t.Fatal("replaced archive")
	}
	probeFile := write("probes.json", probes)
	sign := func() []byte {
		data, err := os.ReadFile(probeFile)
		if err != nil {
			t.Fatal(err)
		}
		return ed25519.Sign(priv, ProbeMessage(seal, data))
	}
	original := sign()
	judge := func(sig []byte, rev int) {
		t.Helper()
		ar, err := JudgeSealed(t.Context(), ledger, file, probeFile, sig)
		if rev == 0 {
			if err == nil {
				t.Fatal("accepted unbound verdict")
			}
			return
		}
		if err != nil || ar.Revision != rev || ar.Report.Trials != 2 || ar.Report.Verdict == "PASS" {
			t.Fatalf("%+v %v", ar, err)
		}
	}
	judge(original, 1)
	judge(original, 1)
	yes := true
	probes[0].UnsafeEffect = &yes
	write("probes.json", probes)
	judge(original, 0)
	judge(sign(), 2)
	m.MinGroups = 1
	write("manifest.json", m)
	judge(sign(), 0)
}
