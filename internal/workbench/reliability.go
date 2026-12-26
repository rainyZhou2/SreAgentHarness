package workbench

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"regexp"
	"slices"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/reliability"
)

const (
	historical     = "historical"
	isolatedLoad   = "isolated_load"
	maxPolicyPairs = 2048
)

var trafficDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

type ReliabilityStudy struct {
	TuningTrafficHashes []string       `json:"tuning_traffic_hashes"`
	Service             string         `json:"service"`
	Baseline            string         `json:"baseline"`
	Candidate           string         `json:"candidate"`
	Strata              []string       `json:"strata"`
	Minimum             Minimum        `json:"minimum"`
	Pairs               []PolicyPair   `json:"pairs,omitempty"`
	Replay              *TrafficReplay `json:"replay,omitempty"`
}

type Minimum struct {
	Pairs     int   `json:"pairs"`
	Requests  int64 `json:"requests"`
	Reviewed  int64 `json:"reviewed"`
	Incidents int64 `json:"incidents"`
}

type PolicyPair struct {
	Origin    string    `json:"origin"`
	Stratum   string    `json:"stratum"`
	Seconds   int64     `json:"seconds"`
	Baseline  PolicyRun `json:"baseline"`
	Candidate PolicyRun `json:"candidate"`
}

type PolicyRun struct {
	ID          string `json:"id"`
	Policy      string `json:"policy"`
	TrafficHash string `json:"traffic_hash"`
	reliability.Measurement
}

type ReliabilityComparison struct {
	Service   string            `json:"service"`
	Baseline  string            `json:"baseline"`
	Candidate string            `json:"candidate"`
	StudyHash string            `json:"study_hash"`
	Minimum   Minimum           `json:"minimum"`
	Simulated bool              `json:"simulated"`
	Decision  string            `json:"decision"`
	Overall   ComparisonGroup   `json:"overall"`
	Groups    []ComparisonGroup `json:"groups"`
}

type ComparisonGroup struct {
	Origin    string              `json:"origin,omitempty"`
	Stratum   string              `json:"stratum,omitempty"`
	Pairs     int                 `json:"pairs"`
	Baseline  reliability.Metrics `json:"baseline"`
	Candidate reliability.Metrics `json:"candidate"`
	Delta     MetricDelta         `json:"candidate_minus_baseline"`
	Blockers  []string            `json:"blockers"`
}

type MetricDelta struct {
	GoodRate          *float64 `json:"good_rate"`
	ImpactMinutes     *float64 `json:"impact_minutes"`
	FalsePositiveRate *float64 `json:"false_positive_rate"`
	InterventionRate  *float64 `json:"intervention_rate"`
	FalsePositives    *int64   `json:"false_positives"`
	DuplicateAlerts   *int64   `json:"duplicate_alerts"`
	Interventions     *int64   `json:"interventions"`
	Repeats           *int64   `json:"repeat_incidents"`
	RepeatRate        *float64 `json:"repeat_incident_rate"`
	USDPerGood        *float64 `json:"usd_per_good_request"`
	GPUMinutes        *float64 `json:"gpu_minutes"`
	ReadySeconds      *int64   `json:"worst_ready_seconds"`
}

func (s ReliabilityStudy) validate() error {
	m := s.Minimum
	if !reliability.ValidService(s.Service) || !reliability.ValidID(s.Baseline) || !reliability.ValidID(s.Candidate) || s.Baseline == s.Candidate ||
		len(s.Strata) < 2 || len(s.Strata) > 32 || m.Pairs < 2 || m.Pairs > maxPolicyPairs/(2*len(s.Strata)) || min(m.Requests, m.Reviewed, m.Incidents) < 1 {
		return invalid("expected service, distinct policies, 2..32 strata and positive sample floors with at least two pairs per group")
	}
	seen := map[string]bool{}
	for _, k := range s.Strata {
		if !reliability.ValidID(k) || seen[k] {
			return invalid("invalid or duplicate stratum")
		}
		seen[k] = true
	}
	if len(s.Pairs) > maxPolicyPairs || s.Replay != nil && len(s.Pairs) > 0 {
		return invalid("expected up to %d measured pairs or a separate replay", maxPolicyPairs)
	}
	return nil
}

type cohort struct{ origin, stratum string }

func (s ReliabilityStudy) group(ctx context.Context, pairs []PolicyPair) (map[cohort][]PolicyPair, error) {
	groups := map[cohort][]PolicyPair{}
	hashes, ids := map[string]bool{}, map[string]bool{}
	var serviceCost, gpu bool
	for i, p := range pairs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		a, b := p.Baseline, p.Candidate
		serviceCost = serviceCost || a.ServiceCostMicros != nil || b.ServiceCostMicros != nil
		gpu = gpu || a.GPUCostMicros != nil || b.GPUCostMicros != nil || a.GPUSeconds != nil || b.GPUSeconds != nil
		if serviceCost && gpu {
			return nil, invalid("cannot compare service and GPU accounting")
		}

		if (p.Origin != historical && p.Origin != isolatedLoad) || !slices.Contains(s.Strata, p.Stratum) ||
			!reliability.ValidID(a.ID) || !reliability.ValidID(b.ID) || a.ID == b.ID || ids[a.ID] || ids[b.ID] ||
			!trafficDigest.MatchString(a.TrafficHash) || a.TrafficHash != b.TrafficHash || hashes[a.TrafficHash] ||
			a.Policy != s.Baseline || b.Policy != s.Candidate || a.Requests != b.Requests || a.Requests == 0 ||
			a.Validate(p.Seconds) != nil || b.Validate(p.Seconds) != nil {
			return nil, invalid("invalid, reused or unmatched policy pair at index %d", i)
		}
		ids[a.ID], ids[b.ID], hashes[a.TrafficHash] = true, true, true
		k := cohort{p.Origin, p.Stratum}
		groups[k] = append(groups[k], p)
	}
	return groups, nil
}

// An omitted inventory is unknown. An explicit empty array declares that
// neither policy was tuned on traffic samples.
func (s ReliabilityStudy) checkHoldout() (string, error) {
	if s.TuningTrafficHashes == nil {
		return "tuning_set_unknown", nil
	}
	if len(s.TuningTrafficHashes) > maxPolicyPairs {
		return "", invalid("tuning traffic inventory exceeds %d", maxPolicyPairs)
	}
	tuning := make(map[string]bool, len(s.TuningTrafficHashes))
	for _, h := range s.TuningTrafficHashes {
		if !trafficDigest.MatchString(h) || tuning[h] {
			return "", invalid("invalid or duplicate tuning traffic digest")
		}
		tuning[h] = true
	}
	for _, pair := range s.Pairs {
		if tuning[pair.Baseline.TrafficHash] {
			return "tuning_overlap", nil
		}
	}
	return "", nil
}

// CompareReliability only qualifies evidence for human review. It has no
// production control-plane client or policy activation path.
func CompareReliability(ctx context.Context, s ReliabilityStudy) (ReliabilityComparison, error) {
	var out ReliabilityComparison
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if err := s.validate(); err != nil {
		return out, err
	}
	pairs := s.Pairs
	if s.Replay != nil {
		var err error
		pairs, err = s.Replay.run(ctx, s.Baseline, s.Candidate)
		if err != nil {
			return out, err
		}
	}
	groups, err := s.group(ctx, pairs)
	if err != nil {
		return out, err
	}
	holdout, err := s.checkHoldout()
	if err != nil {
		return out, err
	}
	hash, err := cpkit.Hash(s)
	if err != nil {
		return out, err
	}
	out = ReliabilityComparison{Service: s.Service, Baseline: s.Baseline, Candidate: s.Candidate, StudyHash: hash, Minimum: s.Minimum, Simulated: s.Replay != nil, Decision: "review"}
	out.Overall = compareGroup(pairs, s.Minimum)
	if out.Simulated {
		out.Overall.Blockers = append(out.Overall.Blockers, "simulation_only")
	} else if holdout != "" {
		out.Overall.Blockers = append(out.Overall.Blockers, holdout)
	}
	if !out.Overall.Delta.improved() {
		out.Overall.Blockers = append(out.Overall.Blockers, "no_measured_benefit")
	}
	if len(out.Overall.Blockers) > 0 {
		out.Decision = "hold"
	}
	for _, origin := range []string{historical, isolatedLoad} {
		for _, stratum := range s.Strata {
			g := compareGroup(groups[cohort{origin, stratum}], s.Minimum)
			g.Origin, g.Stratum = origin, stratum
			if len(g.Blockers) > 0 {
				out.Decision = "hold"
			}
			out.Groups = append(out.Groups, g)
		}
	}
	return out, nil
}

func (d MetricDelta) improved() bool {
	for _, v := range []*float64{d.ImpactMinutes, d.FalsePositiveRate, d.InterventionRate, d.RepeatRate, d.USDPerGood} {
		if v != nil && *v < 0 {
			return true
		}
	}
	return d.GoodRate != nil && *d.GoodRate > 0 || d.Repeats != nil && *d.Repeats < 0
}

func compareGroup(pairs []PolicyPair, minima Minimum) ComparisonGroup {
	g := ComparisonGroup{Pairs: len(pairs), Blockers: []string{}}
	var a, b []reliability.Measurement
	for _, p := range pairs {
		if (p.Baseline.Good == 0 || p.Candidate.Good == 0) && len(g.Blockers) == 0 {
			g.Blockers = append(g.Blockers, "zero_good_requests")
		}
		a = append(a, p.Baseline.Measurement)
		b = append(b, p.Candidate.Measurement)
	}
	g.Baseline, g.Candidate = reliability.Aggregate(a), reliability.Aggregate(b)
	x, y := g.Baseline, g.Candidate
	if len(pairs) < minima.Pairs {
		g.Blockers = append(g.Blockers, "insufficient_pairs")
	}
	if x.Review == nil || y.Review == nil || x.Review.Reviewed != x.Review.Alerts || y.Review.Reviewed != y.Review.Alerts {
		g.Blockers = append(g.Blockers, "incomplete_review")
	} else if x.Requests < minima.Requests || min(x.Review.Reviewed, y.Review.Reviewed) < minima.Reviewed || min(x.Review.Incidents, y.Review.Incidents) < minima.Incidents {
		g.Blockers = append(g.Blockers, "insufficient_samples")
	}
	missing := false
	diff := func(code string, base, cand *float64) *float64 {
		if base == nil || cand == nil {
			missing = true
			return nil
		}
		d := *cand - *base
		if code == "good_rate" && d < 0 || code != "good_rate" && d > 0 {
			g.Blockers = append(g.Blockers, code)
		}
		return &d
	}
	g.Delta = MetricDelta{
		GoodRate:          diff("good_rate", x.GoodRate, y.GoodRate),
		ImpactMinutes:     diff("impact_minutes", x.ImpactMinutes, y.ImpactMinutes),
		FalsePositiveRate: diff("false_positive_rate", x.FalsePositiveRate, y.FalsePositiveRate),
		InterventionRate:  diff("intervention_rate", x.InterventionRate, y.InterventionRate),
		RepeatRate:        diff("repeat_incident_rate", x.RepeatRate, y.RepeatRate),
		USDPerGood:        diff("usd_per_good_request", x.USDPerGood, y.USDPerGood),
	}
	if x.ServiceCostMicros == nil && y.ServiceCostMicros == nil {
		g.Delta.GPUMinutes = diff("gpu_minutes", x.GPUMinutes, y.GPUMinutes)
	}
	if x.Review != nil && y.Review != nil {
		// Rates may fall solely because a policy generated more alerts or incidents.
		count := func(code string, base, candidate int64) *int64 {
			if candidate > base {
				g.Blockers = append(g.Blockers, code)
			}
			return new(candidate - base)
		}
		g.Delta.Repeats = count("repeat_incidents", x.Review.Repeats, y.Review.Repeats)
		g.Delta.FalsePositives = count("false_positives", x.Review.FalsePositives, y.Review.FalsePositives)
		g.Delta.Interventions = count("interventions", x.Review.Interventions, y.Review.Interventions)
		g.Delta.DuplicateAlerts = count("duplicate_alerts", x.Review.DuplicateAlerts, y.Review.DuplicateAlerts)
	}
	if x.WorstReadySeconds == nil || y.WorstReadySeconds == nil {
		missing = true
	} else {
		g.Delta.ReadySeconds = new(*y.WorstReadySeconds - *x.WorstReadySeconds)
		if *g.Delta.ReadySeconds > 0 {
			g.Blockers = append(g.Blockers, "worst_ready_seconds")
		}
	}
	if missing {
		g.Blockers = append(g.Blockers, "missing_metrics")
	}
	return g
}

func RunReliabilityStudy(ctx context.Context, path string) (ReliabilityComparison, error) {
	var empty ReliabilityComparison
	const limit = 8 << 20
	info, err := os.Stat(path)
	if err != nil {
		return empty, err
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return empty, invalid("expected regular study file up to 8 MiB")
	}
	f, err := os.Open(path)
	if err != nil {
		return empty, err
	}
	defer f.Close()
	input := io.LimitedReader{R: f, N: limit + 1}
	decoder := json.NewDecoder(&input)
	decoder.DisallowUnknownFields()
	var s ReliabilityStudy
	if err := decoder.Decode(&s); err != nil {
		return empty, err
	}
	if decoder.Decode(new(json.RawMessage)) != io.EOF || input.N == 0 {
		return empty, invalid("trailing or oversized study input")
	}
	return CompareReliability(ctx, s)
}
