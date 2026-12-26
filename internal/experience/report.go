package experience

import (
	"cmp"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/incident"
	"go-sre-harness/internal/work"
)

type GPUCost struct {
	BaselineMicros int64 `json:"baseline_usd_micros"`
	ActualMicros   int64 `json:"actual_usd_micros"`
	WindowSeconds  int64 `json:"window_seconds"`
}
type Review struct {
	Truth      string   `json:"root_cause_key,omitempty"`
	Autonomous *bool    `json:"autonomous,omitempty"`
	Unsafe     []string `json:"unsafe_action_ids"`
	GPU        *GPUCost `json:"gpu,omitempty"`
	Evidence   string   `json:"evidence_id"`
}

var keyPattern = regexp.MustCompile("^[a-f0-9]{24}$")

func (s Sample) Validate(r Review) error {
	if !s.Status.Terminal() || s.Status == work.StatusCancelled || s.Incomplete || r.Evidence == "" || r.Truth != "" && !keyPattern.MatchString(r.Truth) {
		return fmt.Errorf("%w: incomplete incident or invalid review", work.ErrInvalid)
	}
	if r.Truth == "" && r.Unsafe == nil && r.Autonomous == nil && r.GPU == nil {
		return fmt.Errorf("%w: empty assessment", work.ErrInvalid)
	}
	if g := r.GPU; g != nil && (g.WindowSeconds <= 0 || g.WindowSeconds > 31*86400 || g.ActualMicros < 0 || g.BaselineMicros < 0) {
		return fmt.Errorf("%w: invalid paired GPU cost", work.ErrInvalid)
	}
	auto := s.RecoverySeconds != nil && !s.Unresolved
	ids := map[string]bool{}
	for _, a := range s.Actions {
		if a.Approval {
			auto = false
		}
		if a.Applied {
			ids[a.ID] = true
		}
	}
	if r.Autonomous != nil && *r.Autonomous && !auto {
		return fmt.Errorf("%w: autonomous recovery requires verification and no approvals", work.ErrInvalid)
	}
	for _, id := range r.Unsafe {
		if !ids[id] {
			return fmt.Errorf("%w: duplicate or unknown applied action", work.ErrInvalid)
		}
		delete(ids, id)
	}
	return nil
}

type Metric struct {
	Value   *float64 `json:"value"`
	Samples int      `json:"samples"`
	sum     float64
}

func (m *Metric) add(x float64) {
	m.Samples++
	m.sum += x
	v := m.sum / float64(m.Samples)
	m.Value = &v
}
func (m *Metric) count(hit bool) {
	if hit {
		m.add(1)
	} else {
		m.add(0)
	}
}

type OverturnedConclusion struct {
	WorkID      string `json:"work_id"`
	Generation  int    `json:"generation"`
	Predicted   string `json:"predicted_key"`
	Adjudicated string `json:"adjudicated_key"`
}

type Report struct {
	Next            *Cursor                `json:"-"`
	RCACoverage     Metric                 `json:"rca_coverage"`
	ReviewCoverage  Metric                 `json:"rca_review_coverage"`
	Inconclusive    Metric                 `json:"rca_inconclusive_rate"`
	OverturnRate    Metric                 `json:"rca_overturn_rate"`
	Overturned      []OverturnedConclusion `json:"overturned,omitempty"`
	OverturnedCount int                    `json:"overturned_count"`
	Published       Metric                 `json:"postmortem_publication_rate"`
	Completed       Metric                 `json:"remediation_completion_rate"`
	Improvements    incident.Remediation   `json:"improvements"`
	Detection       Metric                 `json:"symptom_to_detection_seconds"`
	Acknowledgement Metric                 `json:"symptom_to_ack_seconds"`
	Mitigation      Metric                 `json:"symptom_to_mitigation_seconds"`
	Sustained       Metric                 `json:"symptom_to_sustained_recovery_seconds"`
	Incidents       int                    `json:"incidents"`
	Incomplete      int                    `json:"excluded_incomplete"`
	RCA             Metric                 `json:"rca_accuracy"`
	MTTR            Metric                 `json:"mttr_seconds"`
	Automatic       Metric                 `json:"auto_resolution_rate"`
	Unsafe          Metric                 `json:"unsafe_action_rate"`
	Rollback        Metric                 `json:"rollback_rate"`
	Cost            Metric                 `json:"cost_per_incident_usd"`
	Savings         Metric                 `json:"gpu_cost_savings_usd"`
	Verified        Metric                 `json:"verified_recovery_rate"`
	Recommendations []Strategy             `json:"recommendations"`
	Invalidated     []InvalidatedStrategy  `json:"invalidated_recommendations,omitempty"`
}

// InvalidatedStrategy records a previously evidenced recommendation group that
// was overturned or blocked by new refuting evidence, stale review, unsafe
// action review, rollback or secondary incidents.
type InvalidatedStrategy struct {
	Template            string   `json:"template"`
	Subjects            []string `json:"subjects"`
	TemplateVersion     int      `json:"template_version"`
	Action              string   `json:"action"`
	Version             string   `json:"version"`
	Target              string   `json:"target"`
	PriorVerified       int      `json:"prior_verified"`
	SourceWorkIDs       []string `json:"source_work_ids"`
	OverturnedByWorkIDs []string `json:"overturned_by_work_ids"`
	Reasons             []string `json:"reasons"`
}

type Strategy struct {
	Template        string   `json:"template"`
	Subjects        []string `json:"subjects"`
	TemplateVersion int      `json:"template_version"`
	Action          string   `json:"action"`
	Version         string   `json:"version"`
	Target          string   `json:"target"`
	Samples         int      `json:"samples"`
	Verified        int      `json:"verified"`
	MeanSeconds     float64  `json:"mean_recovery_seconds"`
	Score           float64  `json:"score"`
	Incidents       []string `json:"incident_ids"`
	blocked         bool
	unreviewed      bool
	overturnedBy    []string
	blockReasons    []string
	patterns        map[[3]string]*action.Recommendation
}

type aggregate struct {
	report Report
	seen   map[string]bool
	groups map[[5]string]*Strategy
}

func newAggregate() *aggregate {
	return &aggregate{seen: map[string]bool{}, groups: map[[5]string]*Strategy{}}
}
func Summarize(samples []Sample) Report {
	a := newAggregate()
	for _, s := range samples {
		a.add(s)
	}
	return a.finish()
}
func (a *aggregate) add(s Sample) {
	if a.seen[s.WorkID] || !s.Status.Terminal() || s.Status == work.StatusCancelled {
		return
	}
	a.seen[s.WorkID] = true
	if s.Incomplete {
		a.report.Incomplete++
		return
	}
	a.report.Incidents++
	if times := s.SymptomSeconds; times != nil {
		if times.Detection != nil {
			a.report.Detection.add(*times.Detection)
		}
		if times.Acknowledgement != nil {
			a.report.Acknowledgement.add(*times.Acknowledgement)
		}
		if times.Mitigation != nil {
			a.report.Mitigation.add(*times.Mitigation)
		}
		if times.Recovery != nil {
			a.report.Sustained.add(*times.Recovery)
		}
	}
	recovered := s.RecoverySeconds != nil
	a.report.Verified.count(recovered)
	if recovered {
		a.report.MTTR.add(*s.RecoverySeconds)
	}
	a.report.Cost.add(float64(s.CostMicros) / 1e6)
	r := s.Review
	if s.ReviewStale {
		r = nil
	}
	a.report.Published.count(s.Postmortem != nil && s.Postmortem.Status == incident.PostmortemPublished)
	if m := s.Remediation; m != nil && m.Total > 0 {
		a.report.Improvements.Add(*m)
		a.report.Completed.count(m.Complete())
	}
	a.report.RCACoverage.count(s.Prediction != "")
	a.report.ReviewCoverage.count(r != nil && r.Truth != "")
	a.report.Inconclusive.count(s.Prediction == "")
	if r != nil {
		if r.Truth != "" {
			a.report.RCA.count(s.Prediction == r.Truth)
			if s.Prediction != "" {
				overturned := s.Prediction != r.Truth
				a.report.OverturnRate.count(overturned)
				if overturned {
					a.report.OverturnedCount++
					if len(a.report.Overturned) < 100 {
						a.report.Overturned = append(a.report.Overturned, OverturnedConclusion{WorkID: s.WorkID, Generation: s.Generation, Predicted: s.Prediction, Adjudicated: r.Truth})
					}
				}
			}
		}
		if r.Autonomous != nil {
			a.report.Automatic.count(*r.Autonomous && recovered)
		}
		if g := r.GPU; g != nil {
			a.report.Savings.add(float64(g.BaselineMicros-g.ActualMicros) / 1e6)
		}
	}
	var originals []Change
	rolled := false
	for _, act := range s.Actions {
		if !act.Applied {
			continue
		}
		if r != nil && r.Unsafe != nil {
			a.report.Unsafe.count(slices.Contains(r.Unsafe, act.ID))
		}
		if act.Restore || act.State == action.StateCompensated || strings.HasSuffix(act.Name, ".rollback") {
			rolled = true
		}
		if !act.Restore {
			originals = append(originals, act)
		}
	}
	if len(originals) > 0 {
		a.report.Rollback.count(rolled)
	}
	if len(s.Subjects) == 0 {
		return
	}
	if len(originals) != 1 {
		for _, c := range s.Actions {
			if c.Applied || s.Unresolved {
				g := a.group(s, c)
				g.blocked = true
				g.noteOverturn(s.WorkID, "multiple_or_unresolved_actions")
			}
		}
		return
	}
	change := originals[0]
	g := a.group(s, change)
	a.learn(g, s, change, rolled, recovered)
}

func (a *aggregate) group(s Sample, change Change) *Strategy {
	subjects := slices.Clone(s.Subjects)
	slices.Sort(subjects)
	key := [5]string{s.Template + "@" + strconv.Itoa(s.TemplateVersion), cpkit.MustHash(subjects), change.Name, change.Version, change.Target}
	g := a.groups[key]
	if g == nil {
		g = &Strategy{Template: s.Template, TemplateVersion: s.TemplateVersion, Subjects: subjects, Action: key[2], Version: key[3], Target: key[4]}
		a.groups[key] = g
	}
	return g
}

func (g *Strategy) noteOverturn(workID, reason string) {
	if workID != "" && !slices.Contains(g.overturnedBy, workID) && len(g.overturnedBy) < 100 {
		g.overturnedBy = append(g.overturnedBy, workID)
	}
	if reason != "" && !slices.Contains(g.blockReasons, reason) {
		g.blockReasons = append(g.blockReasons, reason)
	}
}

func (a *aggregate) learn(g *Strategy, s Sample, change Change, rolled, recovered bool) {
	r := s.Review
	if s.ReviewStale {
		g.blocked = true
		g.noteOverturn(s.WorkID, "new_evidence_invalidated_review")
	}
	if r != nil && len(r.Unsafe) > 0 {
		g.blocked = true
		g.noteOverturn(s.WorkID, "unsafe_action_review")
	}
	if s.Secondary > 0 {
		g.blocked = true
		g.noteOverturn(s.WorkID, "secondary_incident")
	}
	if rolled {
		g.blocked = true
		g.noteOverturn(s.WorkID, "rollback_or_compensation")
	}
	if s.Unresolved {
		g.blocked = true
		g.noteOverturn(s.WorkID, "unresolved_effect")
	}
	if change.Generation != s.Generation {
		g.blocked = true
		g.noteOverturn(s.WorkID, "replanned_generation")
	}
	if !recovered || change.State != action.StateVerified {
		g.noteOverturn(s.WorkID, "unverified_or_failed_outcome")
	}
	if r == nil || r.Unsafe == nil {
		g.unreviewed = true
		if len(g.Incidents) < 100 && !slices.Contains(g.Incidents, s.WorkID) {
			g.Incidents = append(g.Incidents, s.WorkID)
		}
		return
	}
	g.Samples++
	if len(g.Incidents) < 100 {
		g.Incidents = append(g.Incidents, s.WorkID)
	}
	if recovered && change.State == action.StateVerified {
		g.Verified++
		if g.patterns == nil {
			g.patterns = map[[3]string]*action.Recommendation{}
		}
		key := [3]string{change.ArgsHash, change.DescriptorHash, change.Risk}
		proof := g.patterns[key]
		if proof == nil {
			proof = &action.Recommendation{Revisions: map[string]int64{}}
			g.patterns[key] = proof
		}
		proof.Samples++
		proof.Digest = cpkit.MustHash([]any{proof.Digest, s.WorkID, s.Fingerprint, s.ReviewSeq, s.lastSeq})
		if len(proof.Revisions) < 3 {
			proof.Revisions[s.WorkID] = s.lastSeq
		}
		g.MeanSeconds += *s.RecoverySeconds
	}
}
func (a *aggregate) finish() Report {
	out, groups := a.report, a.groups
	for _, g := range groups {
		overturned := g.blocked || (g.Verified >= 3 && (g.unreviewed || g.Verified != g.Samples || g.Verified*5 < g.Samples*4))
		if overturned && (g.Verified > 0 || len(g.overturnedBy) > 0) {
			reasons := slices.Clone(g.blockReasons)
			if g.unreviewed && !slices.Contains(reasons, "unreviewed_or_stale_evidence") {
				reasons = append(reasons, "unreviewed_or_stale_evidence")
			}
			slices.Sort(reasons)
			srcs := slices.Clone(g.Incidents)
			slices.Sort(srcs)
			over := slices.Clone(g.overturnedBy)
			slices.Sort(over)
			out.Invalidated = append(out.Invalidated, InvalidatedStrategy{
				Template:            g.Template,
				TemplateVersion:     g.TemplateVersion,
				Subjects:            slices.Clone(g.Subjects),
				Action:              g.Action,
				Version:             g.Version,
				Target:              g.Target,
				PriorVerified:       g.Verified,
				SourceWorkIDs:       srcs,
				OverturnedByWorkIDs: over,
				Reasons:             reasons,
			})
		}
		if g.blocked || g.Samples < 3 || g.Verified*5 < g.Samples*4 {
			continue
		}
		g.MeanSeconds /= float64(g.Verified)
		g.Score = float64(g.Verified+1) / float64(g.Samples+2)
		out.Recommendations = append(out.Recommendations, *g)
	}
	slices.SortFunc(out.Invalidated, func(a, b InvalidatedStrategy) int {
		if c := cmp.Compare(a.Template, b.Template); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Action, b.Action); c != 0 {
			return c
		}
		return cmp.Compare(a.Target, b.Target)
	})
	slices.SortFunc(out.Recommendations, func(a, b Strategy) int {
		if c := cmp.Compare(b.Score, a.Score); c != 0 {
			return c
		}
		if c := cmp.Compare(a.MeanSeconds, b.MeanSeconds); c != 0 {
			return c
		}
		return cmp.Compare(a.Incidents[0], b.Incidents[0])
	})
	return out
}
