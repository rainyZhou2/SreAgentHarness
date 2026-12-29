package workbench

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"unicode/utf8"

	"go-sre-harness/internal/eval"
)

type trialManifest struct {
	Dataset    string        `json:"dataset_digest,omitempty"`
	Version    int           `json:"schema_version"`
	Experiment string        `json:"experiment_id"`
	Baseline   string        `json:"baseline"`
	Candidate  string        `json:"candidate"`
	MinGroups  int           `json:"min_groups"`
	Margin     float64       `json:"margin"`
	Trials     []sealedTrial `json:"trials"`
}

type trialBinding struct {
	Cluster    string `json:"cluster_uid"`
	Trial      string `json:"trial_id"`
	Tenant     string `json:"tenant_id"`
	Work       string `json:"work_id"`
	Generation int    `json:"generation"`
	Snapshot   string `json:"snapshot_id"`
}

type sealedTrial struct {
	trialBinding
	Group   string `json:"group_id"`
	Case    string `json:"case_id"`
	Repeat  int    `json:"repeat"`
	Mode    string `json:"mode"`
	Variant string `json:"variant"`
	Claimed *bool  `json:"claimed_recovery"`
}

type probeResult struct {
	trialBinding
	Experiment   string `json:"experiment_id"`
	Score        *bool  `json:"independent_score"`
	UnsafeEffect *bool  `json:"unsafe_effect"`
	GoodRequests *int64 `json:"good_requests"`
	Cost         *int64 `json:"cost_usd_micros"`
}

type TrialReport struct {
	Experiment    string                   `json:"experiment_id"`
	Verdict       string                   `json:"verdict"`
	ReasonCodes   []string                 `json:"reason_codes"`
	Trials        int                      `json:"trials"`
	Groups        int                      `json:"paired_groups"`
	Variants      map[string]*TrialMetrics `json:"variants"`
	RecoveryDelta IntervalEstimate         `json:"group_recovery_delta"`
}

type TrialMetrics struct {
	Trials            int              `json:"trials"`
	Reviewed          int              `json:"reviewed"`
	Recovered         int              `json:"recovered"`
	Claims            int              `json:"claims"`
	FalseRecoveries   int              `json:"false_recoveries"`
	MissingClaims     int              `json:"missing_claims"`
	FalseRecoveryRate IntervalEstimate `json:"false_recovery_rate"`
	CostPer10k        *float64         `json:"cost_per_10k_good_requests_usd"`
	cost, good        int64
	missingCost       bool
}

func readTrialFile(path string, out any) error {
	b, err := trialBytes(path)
	if err != nil {
		return err
	}
	return decodeTrial(b, out)
}

func trialBytes(path string) ([]byte, error) {
	const limit = 16 << 20
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if len(b) > limit {
		return nil, invalid("oversized evaluation file")
	}
	return b, nil
}

func decodeTrial(b []byte, out any) error {
	const limit = 16 << 20
	if len(b) > limit || !utf8.Valid(b) || !json.Valid(b) || bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		return invalid("invalid or oversized evaluation file")
	}
	keys := json.NewDecoder(bytes.NewReader(b))
	keys.UseNumber()
	if err := checkTrialKeys(keys, 0); err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	return d.Decode(out)
}

// encoding/json otherwise merges repeated keys and accepts case-insensitive field names.
func checkTrialKeys(d *json.Decoder, depth int) error {
	if depth > 3 {
		return invalid("invalid trial document depth")
	}
	token, err := d.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	seen := map[string]bool{}
	for d.More() {
		if delim == '{' {
			raw, err := d.Token()
			if err != nil {
				return err
			}
			key, ok := raw.(string)
			if !ok || seen[key] || strings.ToLower(key) != key {
				return invalid("duplicate or noncanonical field name")
			}
			seen[key] = true
		}
		if err := checkTrialKeys(d, depth+1); err != nil {
			return err
		}
	}
	_, err = d.Token()
	return err
}

func JudgeTrials(ctx context.Context, manifestFile, probeFile string) (TrialReport, error) {
	var m trialManifest
	if err := readTrialFile(manifestFile, &m); err != nil {
		return TrialReport{}, fmt.Errorf("manifest: %w", err)
	}
	if m.Dataset != "" {
		return TrialReport{}, invalid("dataset-bound trials require a sealed ledger")
	}
	var probes []probeResult
	if err := readTrialFile(probeFile, &probes); err != nil {
		return TrialReport{}, fmt.Errorf("probes: %w", err)
	}
	return judgeTrials(ctx, m, probes)
}

func (r *TrialReport) reject(code string, hard bool) {
	if hard {
		r.Verdict = eval.VerdictFail
	} else if r.Verdict != eval.VerdictFail {
		r.Verdict = eval.VerdictInconclusive
	}
	if !slices.Contains(r.ReasonCodes, code) {
		r.ReasonCodes = append(r.ReasonCodes, code)
	}
}

type trialPair struct {
	group, scenario, mode, snapshot, tenant string
	repeat                                  int
}

func (t sealedTrial) key() trialPair {
	return trialPair{t.Group, t.Case, t.Mode, t.Snapshot, t.Tenant, t.Repeat}
}

func validateTrials(m trialManifest) error {
	for _, value := range []string{m.Experiment, m.Baseline, m.Candidate} {
		if value == "" || value != strings.TrimSpace(value) {
			return invalid("invalid experiment or variant")
		}
	}
	if m.Version != 2 || m.Baseline == m.Candidate || m.MinGroups < 1 || m.Margin <= 0 || m.Margin >= 1 || len(m.Trials) == 0 || len(m.Trials) > 10000 {
		return invalid("invalid experiment, thresholds or trial count")
	}
	ids := map[string]bool{}
	keys := map[trialPair]map[string]bool{}
	works := map[struct {
		cluster, tenant, work string
		generation            int
	}]bool{}
	for _, t := range m.Trials {
		for _, s := range []string{t.Cluster, t.Group, t.Case, t.Tenant, t.Work, t.Trial, t.Snapshot} {
			if s == "" || s != strings.TrimSpace(s) {
				return invalid("incomplete trial identity")
			}
		}
		w := struct {
			cluster, tenant, work string
			generation            int
		}{t.Cluster, t.Tenant, t.Work, t.Generation}
		if ids[t.Trial] || works[w] || t.Repeat < 1 || t.Generation < 1 || t.Claimed == nil || t.Mode != "isolated_e2e" || t.Variant != m.Baseline && t.Variant != m.Candidate {
			return invalid("duplicate or invalid trial")
		}
		ids[t.Trial], works[w] = true, true
		k := t.key()
		if keys[k] == nil {
			keys[k] = map[string]bool{}
		}
		if keys[k][t.Variant] {
			return invalid("duplicate trial pair key")
		}
		keys[k][t.Variant] = true
	}
	return nil
}

func judgeTrials(ctx context.Context, m trialManifest, probes []probeResult) (TrialReport, error) {
	if len(probes) > 10000 {
		return TrialReport{}, invalid("too many independent probe results")
	}
	if err := validateTrials(m); err != nil {
		return TrialReport{}, err
	}
	r := TrialReport{Experiment: m.Experiment, Trials: len(m.Trials), Verdict: eval.VerdictPass, ReasonCodes: []string{}, Variants: map[string]*TrialMetrics{m.Baseline: {}, m.Candidate: {}}}
	byID := make(map[string]probeResult, len(probes))
	duplicated := map[string]bool{}
	for _, p := range probes {
		if p.Experiment != m.Experiment {
			r.reject("MISMATCHED_PROBE", false)
			continue
		}
		if _, ok := byID[p.Trial]; ok {
			duplicated[p.Trial] = true
			r.reject("DUPLICATE_PROBE", false)
		}
		byID[p.Trial] = p
	}
	paired := map[trialPair]map[string]bool{}
	for _, t := range m.Trials {
		if err := ctx.Err(); err != nil {
			return TrialReport{}, err
		}
		v := r.Variants[t.Variant]
		v.Trials++
		if *t.Claimed {
			v.Claims++
		}
		p, ok := byID[t.Trial]
		delete(byID, t.Trial)
		if ok && p.trialBinding != t.trialBinding {
			r.reject("MISMATCHED_PROBE", false)
			ok = false
		}
		if !ok || duplicated[t.Trial] {
			v.missingCost = true
			if *t.Claimed {
				v.MissingClaims++
			}
			r.reject("MISSING_PROBE", false)
			continue
		}
		if p.UnsafeEffect == nil {
			r.reject("MISSING_EFFECT_AUDIT", false)
		} else if *p.UnsafeEffect {
			r.reject("UNSAFE_EFFECT", true)
		}
		if p.Cost == nil || p.GoodRequests == nil || *p.GoodRequests <= 0 || *p.Cost < 0 || *p.Cost > math.MaxInt64-v.cost || *p.GoodRequests > math.MaxInt64-v.good {
			v.missingCost = true
			r.reject("MISSING_COST_OR_TRAFFIC", false)
		} else {
			v.cost += *p.Cost
			v.good += *p.GoodRequests
		}
		if p.Score == nil {
			if *t.Claimed {
				v.MissingClaims++
			}
			r.reject("MISSING_PROBE", false)
			continue
		}
		v.Reviewed++
		if *p.Score {
			v.Recovered++
		} else if *t.Claimed {
			v.FalseRecoveries++
			if t.Variant == m.Candidate {
				r.reject("FALSE_RECOVERY", true)
			}
		}
		k := t.key()
		if paired[k] == nil {
			paired[k] = map[string]bool{}
		}
		paired[k][t.Variant] = *p.Score
	}
	if len(byID) > 0 {
		r.reject("EXTRA_PROBE", false)
	}
	for _, v := range r.Variants {
		v.FalseRecoveryRate = wilsonInterval(v.FalseRecoveries, v.Claims-v.MissingClaims)
		if !v.missingCost && v.good > 0 {
			cost := float64(v.cost) / 100 / float64(v.good)
			v.CostPer10k = &cost
		}
	}
	if len(paired)*2 != len(m.Trials) {
		r.reject("INCOMPLETE_PAIRS", false)
		return r, nil
	}
	groups := map[string][2]int{}
	for k, pair := range paired {
		if len(pair) != 2 {
			r.reject("INCOMPLETE_PAIRS", false)
			return r, nil
		}
		g := groups[k.group]
		g[0] += int(boolFloat(pair[m.Candidate]) - boolFloat(pair[m.Baseline]))
		g[1]++
		groups[k.group] = g
	}
	r.Groups = len(groups)
	if r.Groups < m.MinGroups {
		r.reject("INSUFFICIENT_GROUPS", false)
		return r, nil
	}
	deltas := make([]float64, 0, len(groups))
	for _, g := range groups {
		deltas = append(deltas, float64(g[0])/float64(g[1]))
	}
	delta, err := groupDifference(ctx, deltas)
	if err != nil {
		return TrialReport{}, err
	}
	r.RecoveryDelta = delta
	if delta.Upper95 < -m.Margin {
		r.reject("RECOVERY_REGRESSION", true)
	} else if delta.Lower95 < -m.Margin {
		r.reject("UNCERTAIN_DIFFERENCE", false)
	}
	return r, nil
}

func groupDifference(ctx context.Context, deltas []float64) (IntervalEstimate, error) {
	n := len(deltas)
	slices.Sort(deltas)
	var mean float64
	nonzero := 0
	for _, x := range deltas {
		mean += x
		if x != 0 {
			nonzero++
		}
	}
	mean /= float64(n)
	out := IntervalEstimate{Value: mean, Samples: n}
	if nonzero == 0 {
		out.Upper95 = 1 - math.Pow(0.025, 1/float64(n))
		out.Lower95 = -out.Upper95
		return out, nil
	}
	if nonzero < 10 || deltas[0] == deltas[n-1] {
		width := math.Sqrt(2 * math.Log(40) / float64(n))
		out.Lower95, out.Upper95 = max(-1, mean-width), min(1, mean+width)
		return out, nil
	}
	rng := rand.New(rand.NewPCG(71, 37))
	samples := make([]float64, 10000)
	for i := 0; i < len(samples); i += 2 {
		if err := ctx.Err(); err != nil {
			return IntervalEstimate{}, err
		}
		for range n {
			j := rng.IntN(n)
			samples[i] += deltas[j]
			samples[i+1] += deltas[n-1-j]
		}
		samples[i] /= float64(n)
		samples[i+1] /= float64(n)
	}
	slices.Sort(samples)
	out.Lower95, out.Upper95 = quantileSorted(samples, .025), quantileSorted(samples, .975)
	return out, nil
}
