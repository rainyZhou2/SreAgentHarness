package governance

import "testing"

func TestAttestationReportsWholeReleaseVersion(t *testing.T) {
	in := prodInput()
	in.ReleaseVersion = "1.2.3"
	if got := Evaluate(in).ReleaseVersion; got != "1.2.3" {
		t.Fatalf("release_version = %q, want 1.2.3", got)
	}
	in.ReleaseVersion = ""
	if got := Evaluate(in).ReleaseVersion; got != "dev" {
		t.Fatalf("empty release_version = %q, want dev", got)
	}
}

func TestReleaseGateRejectsMissingProof(t *testing.T) {
	base := Evaluate(prodInput())
	for _, modify := range []func(*Attestation){
		func(a *Attestation) { delete(a.Gates, "audit.sink") },
		func(a *Attestation) { a.Gates["audit.sink"] = Skip },
		func(a *Attestation) { a.Tier = "local" },
		func(a *Attestation) { a.Stage = G2 },
		func(a *Attestation) { a.Mode = "" },
	} {
		cand := Evaluate(prodInput())
		modify(&cand)
		if ReleaseGate(base, cand).OK {
			t.Fatalf("accepted invalid candidate %+v", cand)
		}
	}
	if ReleaseGate(Attestation{}, base).OK {
		t.Fatal("accepted empty baseline")
	}
}
