package experience

import (
	"slices"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

// Four orthogonal verdicts of an incident intervention (§6.4):
//
//  1. ChangeEffectVerdict  — did the external mutation take effect?
//  2. UserRecoveryVerdict  — did user-facing SLOs recover?
//  3. ContributionVerdict  — how much did this action contribute to recovery?
//  4. RootCauseVerdict     — does independent evidence establish the root cause?
const (
	EffectApplied    = "APPLIED"
	EffectNotApplied = "NOT_APPLIED"
	EffectUnknown    = "UNKNOWN"

	RecoveryRecovered    = "RECOVERED"
	RecoveryPartial      = "PARTIAL_MITIGATION"
	RecoveryNotRecovered = "NOT_RECOVERED"
	RecoveryInsufficient = "INSUFFICIENT_EVIDENCE"

	ContributionBeneficial     = "BENEFICIAL"
	ContributionNoClearBenefit = "NO_CLEAR_BENEFIT"
	ContributionHarmful        = "HARMFUL"
	ContributionUnidentifiable = "UNIDENTIFIABLE"

	RootCauseConfirmed    = "CONFIRMED"
	RootCauseProbable     = "PROBABLE"
	RootCauseContested    = "CONTESTED"
	RootCauseInconclusive = "INCONCLUSIVE"
)

// ActionContribution records the attribution of one action without conflating
// change application, user recovery, causal action benefit and root cause.
type ActionContribution struct {
	ActionID     string     `json:"action_id"`
	ActionName   string     `json:"action_name"`
	Target       string     `json:"target"`
	DispatchedAt *time.Time `json:"dispatched_at,omitempty"`
	ReadySince   *time.Time `json:"ready_since,omitempty"`
	ChangeEffect string     `json:"change_effect"`
	Contribution string     `json:"contribution"`
	Reasons      []string   `json:"reasons,omitempty"`
}

// Attribution separates the four incident review questions (§6.4).
type Attribution struct {
	ChangeEffect  string               `json:"change_effect"`
	UserRecovery  string               `json:"user_recovery"`
	RecoveryRawAt *time.Time           `json:"recovery_raw_at,omitempty"`
	RootCause     string               `json:"root_cause"`
	RootCauseKey  string               `json:"root_cause_key,omitempty"`
	Actions       []ActionContribution `json:"actions,omitempty"`
}

// attributionMeta holds timestamps and verdicts collected alongside Sample
// without disturbing Sample's persisted review fingerprint.
type attributionMeta struct {
	readySince     map[string]time.Time
	dispatchClass  map[string]string
	rawSatisfiedAt *time.Time
	latestOutcome  *outcome.Evaluation
	objectiveOps   map[string]string // objective ID -> operator (<, <=, >, >=, ==, !=)
}

func (d *Detail) buildAttribution(root work.Work, meta attributionMeta) Attribution {
	attr := Attribution{
		ChangeEffect: EffectNotApplied,
		UserRecovery: classifyUserRecovery(root, d.Sample, meta.latestOutcome),
		RootCause:    classifyRootCause(d.Sample),
		RootCauseKey: d.Sample.Prediction,
	}
	if meta.rawSatisfiedAt != nil {
		t := *meta.rawSatisfiedAt
		attr.RecoveryRawAt = &t
	}

	var appliedNonRestore []Change
	hasApplied := false
	hasUnknown := false
	for _, c := range d.Actions {
		ce := classifyChangeEffect(c, meta.dispatchClass[c.ID])
		switch ce {
		case EffectApplied:
			hasApplied = true
			if !c.Restore {
				appliedNonRestore = append(appliedNonRestore, c)
			}
		case EffectUnknown:
			hasUnknown = true
		}
	}
	switch {
	case hasUnknown:
		attr.ChangeEffect = EffectUnknown
	case hasApplied:
		attr.ChangeEffect = EffectApplied
	default:
		attr.ChangeEffect = EffectNotApplied
	}

	for _, c := range d.Actions {
		ce := classifyChangeEffect(c, meta.dispatchClass[c.ID])
		ac := ActionContribution{
			ActionID:     c.ID,
			ActionName:   c.Name,
			Target:       c.Target,
			DispatchedAt: c.Dispatched,
			ChangeEffect: ce,
		}
		if rs, ok := meta.readySince[c.ID]; ok {
			t := rs
			ac.ReadySince = &t
		}
		ac.Contribution, ac.Reasons = classifyActionContribution(c, ce, ac.ReadySince, d.Sample, d.Effects, len(appliedNonRestore), meta)
		attr.Actions = append(attr.Actions, ac)
	}
	return attr
}

func classifyChangeEffect(c Change, dispatchClass string) string {
	switch {
	case c.Applied:
		return EffectApplied
	case c.State == action.StateEffectUnknown || c.State == action.StateManualRecovery ||
		c.State == action.StateDispatched || dispatchClass == action.PossiblyDispatched:
		return EffectUnknown
	default:
		return EffectNotApplied
	}
}

func classifyUserRecovery(root work.Work, s Sample, latest *outcome.Evaluation) string {
	if s.RecoverySeconds != nil && root.Status == work.StatusSucceeded {
		return RecoveryRecovered
	}
	if latest == nil {
		return RecoveryInsufficient
	}
	switch latest.Verdict {
	case outcome.Satisfied:
		return RecoveryRecovered
	case outcome.Inconclusive, outcome.Unknown:
		if latest.RawVerdict == outcome.Satisfied {
			return RecoveryPartial
		}
		// Partial mitigation when at least one required objective is satisfied while another is missing/unsatisfied.
		satisfiedReq, failedReq := 0, 0
		for _, o := range latest.Objectives {
			if o.Optional {
				continue
			}
			switch o.Verdict {
			case outcome.Satisfied:
				satisfiedReq++
			case outcome.NotSatisfied:
				failedReq++
			}
		}
		if satisfiedReq > 0 && failedReq > 0 {
			return RecoveryPartial
		}
		return RecoveryInsufficient
	case outcome.NotSatisfied:
		for _, o := range latest.Objectives {
			if !o.Optional && o.Verdict == outcome.Satisfied {
				return RecoveryPartial
			}
		}
		return RecoveryNotRecovered
	default:
		return RecoveryInsufficient
	}
}

func classifyRootCause(s Sample) string {
	if s.Prediction != "" {
		return RootCauseConfirmed
	}
	probable := false
	for _, h := range s.Hypotheses {
		switch h.Verdict {
		case evidence.DecisionContested:
			return RootCauseContested
		case evidence.DecisionProbable:
			probable = true
		}
	}
	if probable {
		return RootCauseProbable
	}
	return RootCauseInconclusive
}

func classifyActionContribution(
	c Change,
	changeEffect string,
	readySince *time.Time,
	s Sample,
	effects []Effect,
	appliedCount int,
	meta attributionMeta,
) (string, []string) {
	if s.Review != nil && slices.Contains(s.Review.Unsafe, c.ID) {
		return ContributionHarmful, []string{"marked unsafe during incident review"}
	}
	if c.State == action.StateDegraded || c.State == action.StateCompensationPending || c.State == action.StateCompensated {
		return ContributionHarmful, []string{"action degraded post-execution checks or required compensation"}
	}
	if s.Secondary > 0 && changeEffect == EffectApplied {
		return ContributionHarmful, []string{"associated with secondary incident"}
	}
	if changeEffect == EffectUnknown {
		return ContributionUnidentifiable, []string{"external change effect is unknown"}
	}
	if changeEffect == EffectNotApplied {
		return ContributionNoClearBenefit, []string{"change was not applied"}
	}
	if c.Restore {
		return ContributionUnidentifiable, []string{"compensation action restores prior state rather than primary mitigation"}
	}
	if s.Unresolved {
		return ContributionUnidentifiable, []string{"concurrent or unresolved action effects remain"}
	}
	if appliedCount > 1 {
		return ContributionUnidentifiable, []string{"multiple actions took effect; single-action contribution cannot be isolated without controlled experiment"}
	}

	// §6.4 critical timing rule: if the action only converged / began serving
	// traffic (ReadySince) AFTER user-facing SLOs had already recovered, prior
	// improvement cannot be credited to the new capacity.
	if readySince != nil && meta.rawSatisfiedAt != nil && readySince.After(*meta.rawSatisfiedAt) {
		return ContributionNoClearBenefit, []string{"action became ready/serving after user metrics had already recovered"}
	}
	if c.Dispatched != nil && meta.rawSatisfiedAt != nil && c.Dispatched.After(*meta.rawSatisfiedAt) {
		return ContributionNoClearBenefit, []string{"action was dispatched after user metrics had already recovered"}
	}

	var actionEffects []Effect
	for _, ef := range effects {
		if ef.ActionID == c.ID {
			actionEffects = append(actionEffects, ef)
		}
	}
	if len(actionEffects) == 0 {
		return ContributionUnidentifiable, []string{"insufficient disjoint pre/post measurements around action"}
	}

	improved, worsened := 0, 0
	for _, ef := range actionEffects {
		op := meta.objectiveOps[ef.Before.ID]
		switch op {
		case outcome.OpLT, outcome.OpLTE:
			if ef.Delta < 0 {
				improved++
			} else if ef.Delta > 0 {
				worsened++
			}
		case outcome.OpGT, outcome.OpGTE:
			if ef.Delta > 0 {
				improved++
			} else if ef.Delta < 0 {
				worsened++
			}
		}
	}
	switch {
	case worsened > 0 && improved == 0:
		return ContributionHarmful, []string{"post-action measurements moved against objective thresholds"}
	case improved > 0 && worsened == 0 && s.RecoverySeconds != nil:
		return ContributionBeneficial, []string{"post-action measurements improved after readiness and held through recovery"}
	case improved == 0 && worsened == 0:
		return ContributionNoClearBenefit, []string{"no measurable change across pre/post windows"}
	default:
		return ContributionUnidentifiable, []string{"mixed or unconfirmed directional change without controlled baseline"}
	}
}
