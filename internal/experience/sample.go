package experience

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/incident"
	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/quota"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workeval"
)

type Ledger interface {
	GoalSubjectRefsFor(context.Context, string, []string) ([]string, error)
	PostmortemsFor(context.Context, string, string) ([]work.Work, error)
	IncidentDuty(context.Context, string, string) (*duty.State, error)
	workeval.Ledger
	WorkGraph(context.Context, string, string) (work.Graph, error)
	SecondaryIncidentsFor(context.Context, string, string) ([]work.SecondaryIncident, error)
	IncidentReview(context.Context, string, string) (*Assessment, error)
}
type Change struct {
	ArgsHash       string       `json:"args_hash"`
	DescriptorHash string       `json:"descriptor_hash"`
	TargetVersion  string       `json:"target_version,omitempty"`
	Risk           string       `json:"risk"`
	Generation     int          `json:"generation"`
	ID             string       `json:"id"`
	WorkID         string       `json:"work_id"`
	Name           string       `json:"name"`
	Version        string       `json:"version"`
	Target         string       `json:"target"`
	State          action.State `json:"state"`
	Approval       bool         `json:"human_approval"`
	Applied        bool         `json:"applied"`
	Restore        bool         `json:"compensation"`
	Dispatched     *time.Time   `json:"dispatched_at,omitempty"`
	GPUUnits       int64        `json:"gpu_units,omitempty"`
}
type Hypothesis struct {
	WorkID     string   `json:"work_id"`
	Key        string   `json:"key"`
	Statement  string   `json:"statement"`
	Supporting []string `json:"supporting"`
	Refuting   []string `json:"refuting"`
	Verdict    string   `json:"verdict,omitempty"`
}
type Measurement struct {
	From       *time.Time `json:"observed_from,omitempty"`
	Through    *time.Time `json:"observed_through,omitempty"`
	WorkID     string     `json:"work_id"`
	ID         string     `json:"objective"`
	Evaluation string     `json:"evaluation_id"`
	At         time.Time  `json:"at"`
	Value      float64    `json:"value"`
}
type Sample struct {
	Postmortem       *incident.PostmortemView `json:"postmortem,omitempty"`
	Remediation      *incident.Remediation    `json:"remediation,omitempty"`
	SymptomSeconds   *duty.Timing             `json:"symptom_seconds,omitempty"`
	GoalHash         string                   `json:"goal_hash,omitempty"`
	TemplateHash     string                   `json:"template_hash"`
	lastSeq          int64
	EvidenceSnapshot string        `json:"evidence_snapshot"`
	Scope            []string      `json:"resource_scope"`
	TemplateVersion  int           `json:"template_version"`
	WorkID           string        `json:"work_id"`
	Generation       int           `json:"generation"`
	Template         string        `json:"template"`
	Subjects         []string      `json:"subjects"`
	Status           work.Status   `json:"status"`
	CreatedAt        time.Time     `json:"created_at"`
	CostMicros       int64         `json:"agent_cost_usd_micros"`
	RecoverySeconds  *float64      `json:"verified_recovery_seconds"`
	Prediction       string        `json:"confirmed_root_cause_key,omitempty"`
	Secondary        int           `json:"secondary_incidents"`
	Actions          []Change      `json:"actions"`
	Hypotheses       []Hypothesis  `json:"hypotheses"`
	Measurements     []Measurement `json:"measurements"`
	Unresolved       bool          `json:"unresolved_effects"`
	Incomplete       bool          `json:"incomplete"`
	Fingerprint      string        `json:"fingerprint"`
	Review           *Review       `json:"review,omitempty"`
	ReviewSeq        int64         `json:"review_seq"`
	ReviewStale      bool          `json:"review_stale,omitempty"`
}
type Assessment struct {
	Review
	Fingerprint string `json:"fingerprint"`
	ExpectedSeq int64  `json:"expected_review_seq"`
	Seq         int64  `json:"-"`
	Reviewer    string `json:"-"`
}
type Source struct {
	Ledger Ledger
}

type Detail struct {
	runIDs []string
	at     time.Time
	used   map[string]bool
	Sample
	references          *evidence.ReferenceResolver
	Effects             []Effect      `json:"effects,omitempty"`
	Attribution         *Attribution  `json:"attribution,omitempty"`
	Observations        []Observation `json:"observations,omitempty"`
	ObservationsPartial bool          `json:"observations_partial"`
}

func recovery(w work.Work, current []outcome.Evaluation) *float64 {
	if w.Status != work.StatusSucceeded || !w.MachineSuccess() {
		return nil
	}
	if len(current) == 0 || current[0].Verdict != outcome.Satisfied {
		return nil
	}
	seconds := current[0].EvaluatedAt.Sub(w.CreatedAt).Seconds()
	return &seconds
}

func (src Source) Read(ctx context.Context, w work.Work, at time.Time, details bool) (Detail, error) {
	var d Detail
	d.at = at
	if (w.Kind != work.KindIncident && w.Kind != work.KindAIInfra) || w.ParentID != "" {
		return d, fmt.Errorf("%w: expected root incident", work.ErrInvalid)
	}
	d.Sample = Sample{lastSeq: w.LastSeq, WorkID: w.ID, Generation: w.Generation, Subjects: w.Goal.SubjectRefs, Status: w.Status, Template: w.Template.ID, TemplateVersion: w.Template.Version, CreatedAt: w.CreatedAt}
	if w.Goal.Success != nil {
		d.GoalHash = w.Goal.Success.Hash()
	}
	d.TemplateHash = cpkit.MustHash(w.Template)
	graph, err := src.Ledger.WorkGraph(ctx, w.TenantID, w.ID)
	if err != nil {
		return d, err
	}
	if len(graph.Nodes) > 32 || graph.RootID != w.ID {
		return d, work.ErrLimit
	}
	secondary, err := src.Ledger.SecondaryIncidentsFor(ctx, w.TenantID, w.ID)
	if err != nil {
		return d, err
	}
	d.Secondary = len(secondary)
	if d.Secondary > 100 {
		d.Incomplete = true
	}
	parts := []work.Work{w}
	for _, node := range graph.Nodes {
		if node.ID == w.ID {
			continue
		}
		child, err := src.Ledger.GetWork(ctx, w.TenantID, node.ID)
		if err != nil {
			return d, err
		}
		if child.TenantID != w.TenantID || child.RootID != w.ID {
			return d, work.ErrNotFound
		}
		if !child.Status.Terminal() {
			d.Incomplete = true
		}
		parts = append(parts, child)
	}
	meta := attributionMeta{
		readySince:    map[string]time.Time{},
		dispatchClass: map[string]string{},
		objectiveOps:  map[string]string{},
	}
	// Keep the cost and unresolved effects of old branches, but never let
	// them supply measurements or a diagnosis for the current generation.
	current := map[string]bool{w.ID: true}
	queue := []work.Work{w}
	for len(queue) > 0 {
		parent := queue[0]
		queue = queue[1:]
		for _, child := range incident.CurrentChildren(parent, parts) {
			if !current[child.ID] {
				queue = append(queue, child)
				current[child.ID] = true
			}
		}
	}
	var runIDs []string
	for _, part := range parts {
		d.Scope = append(d.Scope, part.Goal.SubjectRefs...)
		if part.Template.RepeatFrom != "" {
			d.Incomplete = true
		}
		d.CostMicros += part.CostMicros
		if err := src.collectActions(ctx, &d, part, &meta); err != nil {
			return d, err
		}
		if !current[part.ID] {
			continue
		}
		if err := src.collect(ctx, &d, part, at, &meta); err != nil {
			return d, err
		}
		if details {
			links, err := src.Ledger.ListRunLinks(ctx, w.TenantID, part.ID)
			if err != nil {
				return d, err
			}
			for _, link := range links {
				runIDs = append(runIDs, link.RunID)
			}
		}
	}
	rcaWorks := map[string]bool{w.ID: true}
	for _, child := range incident.CurrentChildren(w, parts) {
		if child.Goal.Labels["child_key"] == "rca" {
			rcaWorks[child.ID] = true
		}
	}
	confirmed := map[string]bool{}
	contested := false
	for _, h := range d.Hypotheses {
		if !rcaWorks[h.WorkID] {
			continue
		}
		if h.Verdict == evidence.DecisionConfirmed {
			confirmed[h.Key] = true
		}
		contested = contested || h.Verdict == evidence.DecisionContested
	}
	if len(confirmed) == 1 && !contested {
		for key := range confirmed {
			d.Prediction = key
		}
	}
	slices.SortFunc(d.Actions, compareAction)
	slices.Sort(d.Scope)
	d.Scope = slices.Compact(d.Scope)
	if details {
		d.Effects = d.Sample.effects()
	}
	d.Fingerprint, err = cpkit.Hash(d.Sample)
	if err != nil {
		return d, err
	}
	// Later progress must not change the independent diagnosis fingerprint.
	related, err := src.Ledger.PostmortemsFor(ctx, w.TenantID, w.ID)
	if err != nil {
		return d, err
	}
	pm, remediation, err := incident.Progress(w, related, at)
	if err != nil {
		return d, err
	}
	d.Postmortem, d.Remediation = &pm, &remediation
	ids := make([]string, 0, len(parts)+len(related))
	for _, part := range parts {
		if part.Generation > 1 {
			ids = append(ids, part.ID)
		}
	}
	for _, item := range related {
		if item.Generation > 1 {
			ids = append(ids, item.ID)
		}
		if item.TenantID != w.TenantID || item.Goal.Labels["source_work"] != w.ID {
			return d, work.ErrInvalid
		}
		d.Scope = append(d.Scope, item.Goal.SubjectRefs...)
	}
	// Run links and action costs include prior generations. Authorize their
	// historical subjects without changing the diagnosis fingerprint.
	if len(ids) > 0 {
		historical, err := src.Ledger.GoalSubjectRefsFor(ctx, w.TenantID, ids)
		if err != nil {
			return d, err
		}
		d.Scope = append(d.Scope, historical...)
	}
	slices.Sort(d.Scope)
	d.Scope = slices.Compact(d.Scope)
	review, err := src.Ledger.IncidentReview(ctx, w.TenantID, w.ID)
	if err != nil {
		return d, err
	}
	if review != nil {
		d.ReviewSeq = review.Seq
		if review.Fingerprint == d.Fingerprint && d.ValidateReview(review.Review) == nil {
			d.Review = &review.Review
		} else {
			d.ReviewStale = true
		}
	}
	if details {
		attr := d.buildAttribution(w, meta)
		d.Attribution = &attr
	}
	d.runIDs = runIDs
	d.ObservationsPartial = len(runIDs) > 0
	return d, nil
}

// LoadObservations reads run artifacts only after the ledger snapshot has closed
// and the caller has been authorized for every resource in the history.
func (d *Detail) LoadObservations(ctx context.Context, tenant string, read func(context.Context, string, string) ([]Observation, bool, error)) error {
	d.ObservationsPartial = false
	d.Observations = nil
	for j, id := range d.runIDs {
		if read == nil || j >= 16 || len(d.Observations) >= 64 {
			d.ObservationsPartial = true
			break
		}
		obs, partial, err := read(ctx, tenant, id)
		if err != nil {
			return err
		}
		d.ObservationsPartial = d.ObservationsPartial || partial
		if len(obs) > 64-len(d.Observations) {
			obs = obs[:64-len(d.Observations)]
			d.ObservationsPartial = true
		}
		d.Observations = append(d.Observations, obs...)
	}
	return nil
}

func compareAction(a, b Change) int {
	if a.Dispatched != nil && b.Dispatched != nil {
		if c := a.Dispatched.Compare(*b.Dispatched); c != 0 {
			return c
		}
	} else if a.Dispatched != nil {
		return -1
	} else if b.Dispatched != nil {
		return 1
	}
	return strings.Compare(a.ID, b.ID)
}

func (src Source) collectActions(ctx context.Context, d *Detail, w work.Work, meta *attributionMeta) error {
	actions, err := src.Ledger.ListActions(ctx, w.TenantID, w.ID)
	if err != nil {
		return err
	}
	if len(actions) >= 500 {
		d.Incomplete = true
	}
	for _, a := range actions {
		c := Change{
			Generation: a.Generation, ID: a.ID, WorkID: w.ID, Name: a.ActionName, Version: a.ActionVersion,
			ArgsHash: a.ArgsHash, DescriptorHash: a.DescriptorHash, Target: a.TargetRef, TargetVersion: a.TargetVersion, State: a.State, Risk: string(a.Risk),
			Approval: slices.ContainsFunc(a.ApprovalLog, func(x action.Approval) bool { return x.Decision != "preauthorized" }) || a.BreakGlass != nil, Restore: a.CompensatesID != "",
			Dispatched: a.DispatchedAt, Applied: a.DispatchClass == action.ConfirmedApplied && !a.DryRun,
		}
		for _, n := range a.Resources {
			if n.Resource == quota.ResourceGPU {
				c.GPUUnits += n.Units
			}
		}
		d.Actions = append(d.Actions, c)
		meta.dispatchClass[a.ID] = a.DispatchClass
		if a.ReadySince != nil && !a.ReadySince.IsZero() {
			meta.readySince[a.ID] = *a.ReadySince
		}
		if a.State == action.StateManualRecovery || a.State == action.StateEffectUnknown || a.State == action.StateDispatched || a.State == action.StateApplied || a.State == action.StateVerifying || a.State == action.StateCompensationPending {
			d.Unresolved = true
		}
	}
	return nil
}

func (src Source) collect(ctx context.Context, d *Detail, w work.Work, at time.Time, meta *attributionMeta) error {
	l, t, id := src.Ledger, w.TenantID, w.ID
	evals, err := l.ListOutcomes(ctx, t, id, 500)
	if err != nil {
		return err
	}
	if len(evals) == 500 {
		d.Incomplete = true
	}
	if id == d.WorkID && w.Kind == work.KindIncident {
		state, err := l.IncidentDuty(ctx, t, id)
		if err != nil {
			return err
		}
		if state != nil && state.Generation == w.Generation {
			timing := incident.MachineTiming(*state, w, evals)
			d.SymptomSeconds = &timing
		}
	}
	if spec := w.SuccessSpec(); spec != nil {
		current := w.CurrentOutcomes(evals)
		if id == d.WorkID {
			d.RecoverySeconds = recovery(w, current)
		}
		for _, o := range append(slices.Clone(spec.AllOf), spec.AnyOf...) {
			if o.Metric != nil && meta.objectiveOps[o.ID] == "" {
				meta.objectiveOps[o.ID] = o.Metric.Operator
			}
		}
		machine := w.MachineSuccess()
		for i := len(current) - 1; i >= 0; i-- {
			v := current[i]
			if id == d.WorkID && machine {
				cp := v
				meta.latestOutcome = &cp
				// Only the uninterrupted recovery interval can be attributed to an action.
				switch {
				case v.RawVerdict != outcome.Satisfied:
					meta.rawSatisfiedAt = nil
				case v.SatisfiedSince != nil && !v.SatisfiedSince.IsZero():
					meta.rawSatisfiedAt = v.SatisfiedSince
				case meta.rawSatisfiedAt == nil:
					meta.rawSatisfiedAt = &cp.EvaluatedAt
				}
			}
			for _, o := range v.Objectives {
				if o.Value != nil {
					d.Measurements = append(d.Measurements, Measurement{WorkID: id, ID: o.ID, Evaluation: v.ID, At: v.EvaluatedAt, Value: *o.Value, From: o.ObservedFrom, Through: o.ObservedThrough})
				}
			}
		}
	}
	hs, err := l.ListHypotheses(ctx, t, id)
	if err != nil || len(hs) == 0 && id != d.WorkID {
		return err
	}
	if len(hs) >= 500 {
		d.Incomplete = true
	}
	ledger, err := l.ListEvidence(ctx, t, id, evidence.MaxDecisionEvidence)
	if err != nil {
		return err
	}
	if len(ledger) >= evidence.MaxDecisionEvidence {
		d.Incomplete = true
	}
	scope := evidence.DecisionScope{TenantID: t, WorkID: id, Generation: w.Generation}
	resolver := evidence.NewReferenceResolver(scope, ledger)
	if id == d.WorkID {
		d.EvidenceSnapshot, err = cpkit.Hash(ledger)
		if err != nil {
			return err
		}
		d.references = resolver
	}
	for _, h := range hs {
		for _, refs := range [][]string{h.Supporting, h.Refuting} {
			for _, ref := range refs {
				if ev, err := resolver.Resolve(ref, ""); err == nil {
					d.rememberEvidence(ev)
				}
			}
		}
		if h.Decision != nil && h.Decision.DecisionScope == scope && h.Decision.Input != nil {
			for _, ev := range h.Decision.Input.Evidence {
				d.rememberEvidence(ev)
			}
		}
		if h.Category != evidence.CatRootCause {
			continue
		}
		entry := Hypothesis{WorkID: id, Key: h.Key, Statement: h.Statement, Supporting: h.Supporting, Refuting: h.Refuting}
		if h.ValidDecisionFor(scope, ledger, at) {
			entry.Verdict = h.Decision.Verdict
		}
		d.Hypotheses = append(d.Hypotheses, entry)
	}
	return nil
}

func (d Detail) ValidateReview(r Review) error {
	if err := d.Validate(r); err != nil {
		return err
	}
	if !cpkit.ValidID(r.Evidence) || d.references == nil {
		return work.ErrInvalid
	}
	ev, err := d.references.Resolve("evidence:"+r.Evidence, "")
	if err != nil || ev.ID != r.Evidence || !ev.UsableAt(d.at) || ev.SourceType == evidence.SourceRun || ev.RunID != "" || ev.Kind == evidence.KindInference {
		return work.ErrInvalid
	}
	if r.Truth != "" {
		if d.used["group:"+ev.Group()] || d.used["hash:"+ev.ContentHash] || d.used["source:"+ev.SourceRef] || ev.ArtifactRef != "" && d.used["artifact:"+ev.ArtifactRef] {
			return work.ErrInvalid
		}
		for _, h := range d.Hypotheses {
			for _, ref := range []string{ev.ID, "evidence:" + ev.ID, ev.SourceRef} {
				if ref != "" && (slices.Contains(h.Supporting, ref) || slices.Contains(h.Refuting, ref)) {
					return work.ErrInvalid
				}
			}
		}
	}
	return nil
}

func (d *Detail) rememberEvidence(ev evidence.Record) {
	if d.used == nil {
		d.used = map[string]bool{}
	}
	if ev.Group() != "" {
		d.used["group:"+ev.Group()] = true
	}
	if ev.ContentHash != "" {
		d.used["hash:"+ev.ContentHash] = true
	}
	if ev.SourceRef != "" {
		d.used["source:"+ev.SourceRef] = true
	}
	if ev.ArtifactRef != "" {
		d.used["artifact:"+ev.ArtifactRef] = true
	}
}
