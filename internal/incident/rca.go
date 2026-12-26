package incident

import (
	"context"
	"fmt"
	"sort"
	"time"

	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/work"
)

// RCAStatus describes current causal knowledge, not service health.
type RCAStatus string

const (
	RCANotStarted    RCAStatus = "NOT_STARTED"
	RCAInvestigating RCAStatus = "INVESTIGATING"
	RCAConfirmed     RCAStatus = "CONFIRMED"
	RCAProbable      RCAStatus = "PROBABLE"
	RCAInconclusive  RCAStatus = "INCONCLUSIVE"
	RCAContested     RCAStatus = "CONTESTED"
)

// DecisionRef is a currently valid root-cause adjudication.
type DecisionRef struct {
	WorkID        string    `json:"work_id"`
	HypothesisKey string    `json:"hypothesis_key"`
	Statement     string    `json:"statement"`
	Verdict       string    `json:"verdict"`
	AdjudicatedAt time.Time `json:"adjudicated_at"`
}

// RCAView aggregates the incident's own adjudications and its direct RCA children.
type RCAView struct {
	Candidates          []Candidate   `json:"candidates,omitempty"`
	CandidatesTruncated bool          `json:"candidates_truncated,omitempty"`
	Status              RCAStatus     `json:"status"`
	RootCauseKnown      bool          `json:"root_cause_known"`
	Decisions           []DecisionRef `json:"decisions,omitempty"`
	OpenHypotheses      int           `json:"open_hypotheses"`
}

type InvestigationLedger interface {
	ListHypotheses(context.Context, string, string) ([]evidence.Hypothesis, error)
	ListEvidence(context.Context, string, string, int) ([]evidence.Record, error)
}

type Finding struct {
	WorkID     string
	Hypothesis evidence.Hypothesis
	Current    bool
}

type Investigation struct {
	RCA      RCAView
	Findings []Finding
}

// Investigate evaluates each decision only against its own Work's evidence.
// The live view and the postmortem share the same policy for conflicting causes.
func Investigate(ctx context.Context, store InvestigationLedger, root work.Work, children []work.Work, now time.Time) (Investigation, error) {
	var result Investigation
	rcaWorks := []work.Work{root}
	for _, child := range CurrentChildren(root, children) {
		if child.Goal.Labels["child_key"] == "rca" {
			rcaWorks = append(rcaWorks, child)
		}
	}
	out := RCAView{Status: RCAInvestigating}
	confirmed := map[string]DecisionRef{}
	probable, inconclusive, contested, active := false, false, false, false
	for _, child := range rcaWorks {
		hypotheses, err := store.ListHypotheses(ctx, child.TenantID, child.ID)
		if err != nil {
			return Investigation{}, fmt.Errorf("RCA Work %s hypotheses: %w", child.ID, err)
		}
		if child.ID != root.ID {
			active = active || !child.Status.Terminal()
			if len(hypotheses) == 0 && child.Status.Terminal() {
				inconclusive = true
			}
		}
		if len(hypotheses) == 0 {
			continue
		}
		if len(hypotheses) >= 500 {
			return Investigation{}, fmt.Errorf("incomplete hypothesis ledger for Work %s: %w", child.ID, work.ErrLimit)
		}
		ledger, err := store.ListEvidence(ctx, child.TenantID, child.ID, evidence.MaxDecisionEvidence)
		if err != nil {
			return Investigation{}, fmt.Errorf("RCA Work %s evidence: %w", child.ID, err)
		}
		scope := evidence.DecisionScope{TenantID: child.TenantID, WorkID: child.ID, Generation: child.Generation}
		resolver := evidence.NewReferenceResolver(scope, ledger)
		for _, h := range hypotheses {
			valid := h.ValidDecisionFor(scope, ledger, now)
			result.Findings = append(result.Findings, Finding{WorkID: child.ID, Hypothesis: h, Current: valid})
			if h.Decision == nil || h.Decision.DecisionScope == scope {
				if len(out.Candidates) < evidence.MaxHypotheses {
					out.Candidates = append(out.Candidates, describeCandidate(child.ID, h, valid, resolver, now))
				} else {
					out.CandidatesTruncated = true
				}
			}
			if h.Category != evidence.CatRootCause {
				continue
			}
			if !valid {
				out.OpenHypotheses++
				inconclusive = true
				continue
			}
			ref := DecisionRef{WorkID: child.ID, HypothesisKey: h.Key, Statement: h.Statement,
				Verdict: h.Decision.Verdict, AdjudicatedAt: h.Decision.AdjudicatedAt}
			out.Decisions = append(out.Decisions, ref)
			switch h.Decision.Verdict {
			case evidence.DecisionConfirmed:
				confirmed[h.Key] = ref
			case evidence.DecisionProbable:
				probable = true
				out.OpenHypotheses++
			case evidence.DecisionContested:
				contested = true
				out.OpenHypotheses++
			default:
				inconclusive = true
				out.OpenHypotheses++
			}
		}
	}
	sort.Slice(out.Decisions, func(i, j int) bool {
		if out.Decisions[i].Statement == out.Decisions[j].Statement {
			return out.Decisions[i].WorkID < out.Decisions[j].WorkID
		}
		return out.Decisions[i].Statement < out.Decisions[j].Statement
	})
	switch {
	case len(rcaWorks) == 1 && len(out.Decisions) == 0 && out.OpenHypotheses == 0:
		out.Status = RCANotStarted
	case len(confirmed) > 1 || contested:
		out.Status = RCAContested
	case len(confirmed) == 1:
		out.Status = RCAConfirmed
		out.RootCauseKnown = true
	case probable:
		out.Status = RCAProbable
	case inconclusive || !active:
		out.Status = RCAInconclusive
	}
	result.RCA = out
	return result, nil
}
