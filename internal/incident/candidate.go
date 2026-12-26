package incident

import (
	"context"
	"slices"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/evidenceplan"
	"go-sre-harness/internal/memory"
	"go-sre-harness/internal/work"
)

// Candidate exposes bounded, read-only observations, never source URLs or executable requests.
type Candidate struct {
	Category       string          `json:"category,omitempty"`
	ReadOnlyChecks []ReadOnlyCheck `json:"read_only_checks,omitempty"`
	WorkID         string          `json:"work_id"`
	Key            string          `json:"hypothesis_key"`
	Statement      string          `json:"statement"`
	Verdict        string          `json:"verdict,omitempty"`
	Supporting     []Observation   `json:"supporting,omitempty"`
	Refuting       []Observation   `json:"refuting,omitempty"`
	Gaps           []string        `json:"gaps,omitempty"`
	NextChecks     []string        `json:"next_checks,omitempty"`
	Truncated      bool            `json:"truncated,omitempty"`
}
type Observation struct {
	ID         string     `json:"id"`
	Source     string     `json:"source"`
	Summary    string     `json:"summary,omitempty"`
	State      string     `json:"state"`
	Relation   string     `json:"relation,omitempty"`
	CapturedAt time.Time  `json:"captured_at"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
	From       *time.Time `json:"occurred_from,omitempty"`
	To         *time.Time `json:"occurred_to,omitempty"`
}

func displayText(s string) string {
	safe, _ := memory.Redact(s)
	return cpkit.Truncate(safe, evidence.MaxStatement)
}

func describeCandidate(id string, h evidence.Hypothesis, current bool, resolver *evidence.ReferenceResolver, now time.Time) Candidate {
	c := Candidate{Category: h.Category, WorkID: id, Key: h.Key, Statement: displayText(h.Statement)}
	add := func(dst *[]Observation, refs []string, run string, accepted bool) {
		for _, ref := range refs {
			if len(*dst) >= 16 {
				c.Truncated = true
				return
			}
			rec, err := resolver.Resolve(ref, run)
			if err != nil {
				c.gap("missing_or_superseded")
				continue
			}
			if slices.ContainsFunc(*dst, func(o Observation) bool { return o.ID == rec.ID }) {
				continue
			}
			state := rec.Quality
			switch {
			case rec.ExpiresAt != nil && !now.Before(*rec.ExpiresAt):
				state = "expired"
			case rec.CapturedAt.After(now) || rec.CapturedAt.IsZero():
				state = "invalid_capture"
			case !accepted && state == evidence.QualityValid || state == "":
				state = "rejected"
			}
			if state != evidence.QualityValid {
				c.gap("refresh_evidence")
			}
			*dst = append(*dst, Observation{ID: rec.ID, Summary: displayText(rec.Summary), Source: rec.SourceType, Relation: rec.Relation, State: state, CapturedAt: rec.CapturedAt, ExpiresAt: rec.ExpiresAt, From: rec.OccurredFrom, To: rec.OccurredTo})
		}
	}
	add(&c.Supporting, h.Supporting, "", true)
	add(&c.Refuting, h.Refuting, "", true)
	if current {
		d := h.Decision
		c.Verdict = d.Verdict
		if len(d.RejectedEvidenceRefs) > 0 {
			c.gap("rejected_evidence")
			for _, env := range d.Input.Results {
				for _, claim := range env.Hypotheses {
					add(&c.Supporting, claim.Supports, env.RunID, false)
					add(&c.Refuting, claim.Refutes, env.RunID, false)
				}
			}
		}
		if d.IndependentSupportCount == 0 {
			c.gap("independent_support")
		}
		if len(d.UnresolvedConflicts) > 0 {
			c.gap("conflicting_evidence")
		}
		for _, check := range d.RequiredNextChecks {
			if len(c.NextChecks) == evidence.MaxNextChecks {
				c.Truncated = true
				break
			}
			c.NextChecks = append(c.NextChecks, displayText(check))
		}
	} else {
		c.gap("adjudication_required")
		c.NextChecks = []string{"Recheck the source observations and compare an independent signal before adjudication."}
	}
	return c
}

func (c *Candidate) gap(code string) {
	for _, g := range c.Gaps {
		if g == code {
			return
		}
	}
	c.Gaps = append(c.Gaps, code)
}

type ReadOnlyCheck struct {
	Tool      string    `json:"tool"`
	Signals   []string  `json:"signals,omitempty"`
	PlannedAt time.Time `json:"planned_at"`
}

// Read the framework plan once per Work. Free-form run suggestions never
// become tools, even when they have the same text as an available tool.
func (i *Investigation) attachPlans(ctx context.Context, store Store, root work.Work, children []work.Work, now time.Time) error {
	byWork := map[string][]evidence.Hypothesis{}
	for _, f := range i.Findings {
		byWork[f.WorkID] = append(byWork[f.WorkID], f.Hypothesis)
	}
	generations := map[string]int{root.ID: root.Generation}
	for _, child := range children {
		generations[child.ID] = child.Generation
	}
	plans := map[string]evidenceplan.Plan{}
	for j := range i.RCA.Candidates {
		c := &i.RCA.Candidates[j]
		if _, ok := plans[c.WorkID]; !ok {
			plans[c.WorkID] = evidenceplan.Plan{}
			event, err := store.LatestEvidencePlan(ctx, root.TenantID, c.WorkID)
			if err != nil {
				return err
			}
			if event == nil || event.Generation != generations[c.WorkID] {
				continue
			}
			p := event.Plan
			if p.Version != evidenceplan.Version || p.At.IsZero() || p.At.After(now) || p.Digest != evidenceplan.Digest(byWork[c.WorkID]) {
				continue
			}
			plans[c.WorkID] = p
		}
		plan := plans[c.WorkID]
		for _, check := range plan.Checks {
			if check.Tool == "" || !slices.Contains(check.Bears, c.Key) || slices.ContainsFunc(c.ReadOnlyChecks, func(r ReadOnlyCheck) bool { return r.Tool == check.Tool }) {
				continue
			}
			if len(c.ReadOnlyChecks) >= evidenceplan.MaxChecks {
				c.Truncated = true
				break
			}
			c.ReadOnlyChecks = append(c.ReadOnlyChecks, ReadOnlyCheck{Tool: check.Tool, Signals: check.TargetObservations, PlannedAt: plan.At})
		}
	}
	return nil
}
