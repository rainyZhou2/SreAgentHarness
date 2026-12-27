package evidence

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/outcome"
)

type Intervention struct {
	Scope                                  DecisionScope
	ActionID, Target, Field, Before, After string
	VerifiedAt                             time.Time
}

type TrialArm struct {
	Unit, Value, Digest, Input string
	Samples, Failures          int
	Measurement                *float64 `json:"measurement,omitempty"`
}

type MatchedTrial struct {
	Start, End         time.Time
	Candidate, Control TrialArm
	ControlFirst       bool
}

// CleanCandidate checks a prospective change against a healthy baseline.
// The trusted probe counts requests exposed to the condition being mitigated.
func (t MatchedTrial) CleanCandidate(before, after string, exposures int) bool {
	return t.CleanComparison(before, after) && exposures > 0 && exposures <= t.Candidate.Samples
}
func (t MatchedTrial) CleanComparison(before, after string) bool {
	return t.matched(before, after) && t.Candidate.Failures == 0 && t.Control.Failures == 0
}

func (t MatchedTrial) MitigationComparison(before, after string, exposures int) bool {
	return t.MitigationMeasured(before, after, exposures) && t.Candidate.Failures == 0
}

func (t MatchedTrial) MitigationMeasured(before, after string, exposures int) bool {
	return t.matched(before, after) && t.Candidate.Failures >= 0 && t.Candidate.Failures <= t.Candidate.Samples && exposures == t.Control.Failures &&
		exposures >= minTrialFailures && exposures <= t.Control.Samples && exposures*100 >= t.Control.Samples*minTrialFailurePercent
}

func (t MatchedTrial) matched(before, after string) bool {
	a, b := t.Candidate, t.Control
	return t.Start.Before(t.End) && before != after && a.Value == after && b.Value == before &&
		experimentLabel.MatchString(a.Unit) && experimentLabel.MatchString(b.Unit) && a.Unit != b.Unit &&
		experimentHash.MatchString(a.Input) && a.Input == b.Input &&
		experimentHash.MatchString(a.Digest) && experimentHash.MatchString(b.Digest) && a.Digest != b.Digest &&
		a.Samples == b.Samples && a.Samples >= minTrialSamples && a.Samples <= maxTrialSamples
}

// Reproduction is supplied by a trusted experiment adapter. Context identifies
// invariant settings and Input identifies the ordered, matched request corpus.
type Reproduction struct {
	Objective     string
	ObservedRatio float64
	Performance   *outcome.Performance `json:"performance,omitempty"`
	Context       string
	Trials        [2]MatchedTrial
}

const (
	minTrialSamples        = 20
	maxTrialSamples        = 1_000_000
	minTrialFailures       = 5
	minTrialFailurePercent = 10
)

var experimentHash = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
var experimentLabel = regexp.MustCompile(`^[A-Za-z0-9._:/@+\[\]-]{1,256}$`)

func (r Reproduction) validBreach() bool {
	if r.Performance != nil {
		return r.ObservedRatio == 0 && r.Performance.Breached()
	}
	return r.ObservedRatio > 0 && r.ObservedRatio <= 1
}

func (r Reproduction) Evidence(c Intervention, now time.Time) (Record, error) {
	first, last := r.Trials[0], r.Trials[1]
	if c.Scope.TenantID == "" || c.Scope.WorkID == "" || c.Scope.Generation < 1 ||
		!experimentLabel.MatchString(r.Objective) || !r.validBreach() ||
		c.VerifiedAt.IsZero() || first.Start.Before(c.VerifiedAt) || last.Start.Before(first.End) || last.End.After(now) ||
		first.ControlFirst == last.ControlFirst || !experimentHash.MatchString(r.Context) {
		return Record{}, fmt.Errorf("%w: invalid experiment scope, sequence or time", ErrInvalid)
	}
	for _, v := range []string{c.ActionID, c.Target, c.Field, c.Before, c.After} {
		if !experimentLabel.MatchString(v) {
			return Record{}, fmt.Errorf("%w: invalid experiment identity", ErrInvalid)
		}
	}
	if c.Before == c.After || first.Candidate.Digest == first.Control.Digest {
		return Record{}, fmt.Errorf("%w: identical treatments", ErrInvalid)
	}
	seen := map[string]bool{}
	for _, t := range r.Trials {
		a, b := t.Candidate, t.Control
		if !t.Start.Before(t.End) || a.Value != c.Before || b.Value != c.After || a.Digest != first.Candidate.Digest || b.Digest != first.Control.Digest {
			return Record{}, fmt.Errorf("%w: inconsistent treatments", ErrInvalid)
		}
		for _, arm := range []TrialArm{a, b} {
			if !experimentLabel.MatchString(arm.Unit) || seen[arm.Unit] ||
				!experimentHash.MatchString(arm.Digest) || !experimentHash.MatchString(arm.Input) || arm.Input != first.Candidate.Input ||
				arm.Samples != first.Candidate.Samples || arm.Samples < minTrialSamples || arm.Samples > maxTrialSamples {
				return Record{}, fmt.Errorf("%w: unmatched or incomplete samples", ErrInvalid)
			}
			seen[arm.Unit] = true
		}
		if r.Performance != nil {
			if a.Failures != 0 || b.Failures != 0 || !r.Performance.Reproduced(a.Measurement, b.Measurement) {
				return Record{}, fmt.Errorf("%w: performance contrast not reproduced", ErrInvalid)
			}
			continue
		}
		if a.Measurement != nil || b.Measurement != nil || b.Failures != 0 || a.Failures < minTrialFailures || a.Failures > a.Samples ||
			a.Failures*100 < a.Samples*minTrialFailurePercent {
			return Record{}, fmt.Errorf("%w: failure contrast not reproduced", ErrInvalid)
		}
	}
	claim := fmt.Sprintf("On %s changing %s from %s to %s reproduced %s failures in both matched trials with clean controls (action %s).", c.Target, c.Field, c.After, c.Before, r.Objective, c.ActionID)
	summary := fmt.Sprintf("Historical incident reproduction on %s. Original setting %s failed %d/%d and %d/%d requests. Mitigation %s failed 0/%d in each control.", c.Field, c.Before, first.Candidate.Failures, first.Candidate.Samples, last.Candidate.Failures, last.Candidate.Samples, c.After, first.Control.Samples)
	if p := r.Performance; p != nil {
		claim = fmt.Sprintf("On %s changing %s from %s to %s reproduced the %s breach (%s) in both matched trials with healthy controls (action %s).", c.Target, c.Field, c.After, c.Before, r.Objective, p.Measure, c.ActionID)
		summary = fmt.Sprintf("Historical %s observed %g, goal %s %g. Original %g and %g, mitigation %g and %g, %d requests per arm.", p.Measure, p.Observed, p.Operator, p.Threshold, *first.Candidate.Measurement, *last.Candidate.Measurement, *first.Control.Measurement, *last.Control.Measurement, first.Candidate.Samples)
	}
	if len(claim) > MaxStatement {
		return Record{}, fmt.Errorf("%w: experiment claim too long", ErrInvalid)
	}
	hash := cpkit.MustHash(struct {
		Change Intervention
		Proof  Reproduction
	}{c, r})
	rec := Record{TenantID: c.Scope.TenantID, WorkID: c.Scope.WorkID, SourceType: SourceExperiment,
		SourceRef: fmt.Sprintf("experiment:%d:%s", c.Scope.Generation, c.ActionID), ContentHash: hash,
		Summary: summary,
		Claims:  []string{claim}, OccurredFrom: &first.Start, OccurredTo: &last.End, CapturedAt: last.End,
		TrustTier: "T1", Kind: KindObservation, Relation: RelCausedBy, Quality: QualityValid, IndependenceGroup: hash}
	if err := rec.Normalize(now); err != nil {
		return Record{}, err
	}
	return rec, nil
}

func (r Record) matchesExperiment(scope DecisionScope, runID, statement string) bool {
	return r.SourceType != SourceExperiment || r.ID == runID && len(r.Claims) == 1 && r.Claims[0] == statement && strings.HasPrefix(r.SourceRef, fmt.Sprintf("experiment:%d:", scope.Generation))
}
