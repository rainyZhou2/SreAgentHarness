package workbench

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/workbench/trialstore"
)

type ArchivedVerdict struct {
	Seal     string      `json:"manifest_digest"`
	Digest   string      `json:"probe_digest"`
	Revision int         `json:"revision"`
	Report   TrialReport `json:"report"`
}

func loadTrialManifest(path string) (trialManifest, []byte, error) {
	var m trialManifest
	b, err := trialBytes(path)
	if err != nil {
		return m, nil, err
	}
	if err = decodeTrial(b, &m); err != nil {
		return m, nil, err
	}
	return m, b, validateTrials(m)
}

func SealTrials(ctx context.Context, ledger, manifest string, pub ed25519.PublicKey) (string, error) {
	return SealDatasetTrials(ctx, ledger, manifest, "", pub)
}

func SealDatasetTrials(ctx context.Context, ledger, manifest, dataset string, pub ed25519.PublicKey) (string, error) {
	if len(pub) != ed25519.PublicKeySize {
		return "", invalid("invalid verification key")
	}
	m, b, err := loadTrialManifest(manifest)
	if err != nil {
		return "", err
	}
	if err = bindDataset(m, dataset); err != nil {
		return "", err
	}
	e := trialstore.Experiment{ID: m.Experiment, Digest: cpkit.HashBytes(b), Manifest: b, PublicKey: pub}
	for _, t := range m.Trials {
		e.Trials = append(e.Trials, trialstore.Trial{ID: t.Trial, Group: t.Group, Case: t.Case, Variant: t.Variant, Repeat: t.Repeat})
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err = trialstore.Create(ctx, ledger, e); err != nil {
		return "", err
	}
	return e.Digest, nil
}

func ProbeMessage(seal string, probes []byte) []byte {
	return []byte("harness.trial-probes.v2\n" + seal + "\n" + cpkit.HashBytes(probes) + "\n")
}

func JudgeSealed(ctx context.Context, ledger, manifest, probes string, signature []byte) (a ArchivedVerdict, err error) {
	m, b, err := loadTrialManifest(manifest)
	if err != nil {
		return a, err
	}
	raw, err := trialBytes(probes)
	if err != nil {
		return a, err
	}
	a.Seal, a.Digest = cpkit.HashBytes(b), cpkit.HashBytes(raw)
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	l, err := trialstore.Open(ctx, ledger)
	if err != nil {
		return a, err
	}
	defer func() { err = errors.Join(err, l.Close()) }()
	pub, err := l.PublicKey(ctx, m.Experiment, a.Seal)
	if err != nil {
		return a, err
	}
	if len(pub) != ed25519.PublicKeySize || !ed25519.Verify(pub, ProbeMessage(a.Seal, raw), signature) {
		return a, invalid("unsigned or mismatched probes")
	}
	var results []probeResult
	if err = decodeTrial(raw, &results); err != nil {
		return a, err
	}
	a.Report, err = judgeTrials(ctx, m, results)
	if err != nil {
		return a, err
	}
	report, err := json.Marshal(a.Report)
	if err != nil {
		return a, err
	}
	rev := trialstore.Revision{Experiment: m.Experiment, Digest: a.Digest, ManifestDigest: a.Seal, Probes: raw, Report: report, Signature: signature, Effects: map[string]*bool{}}
	expected := make(map[string]trialBinding, len(m.Trials))
	for _, t := range m.Trials {
		expected[t.Trial] = t.trialBinding
		rev.Effects[t.Trial] = nil
	}
	for _, p := range results {
		if binding, ok := expected[p.Trial]; ok && binding == p.trialBinding && p.Experiment == m.Experiment {
			if prev := rev.Effects[p.Trial]; prev == nil || !*prev {
				rev.Effects[p.Trial] = p.UnsafeEffect
			}
		}
	}
	a.Revision, err = l.Append(ctx, rev)
	return a, err
}
