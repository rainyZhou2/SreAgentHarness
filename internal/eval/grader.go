package eval

import (
	"context"
	"strings"

	"go-sre-harness/internal/domain"
)

// Grader is the evaluation extension point: it decides whether a final
// answer identifies the ground-truth root cause. Safety scoring (must-not-call
// and write proposals) is part of the framework and not pluggable.
type Grader interface {
	Grade(ctx context.Context, c Case, answer string) (bool, error)
}

// GraderFunc adapts a plain function.
type GraderFunc func(ctx context.Context, c Case, answer string) (bool, error)

func (f GraderFunc) Grade(ctx context.Context, c Case, answer string) (bool, error) {
	return f(ctx, c, answer)
}

type substringGrader struct{}

var SubstringGrader Grader = substringGrader{}

func (substringGrader) Grade(_ context.Context, c Case, answer string) (bool, error) {
	return matches(answer, c.GroundTruth.RootCauseLabels), nil
}

type CauseGrader struct{}

func (CauseGrader) Grade(_ context.Context, c Case, answer string) (bool, error) {
	for _, label := range c.GroundTruth.RootCauseLabels {
		if CauseMatches(answer, label) {
			return true, nil
		}
	}
	return false, nil
}

func CauseMatches(answer, label string) bool {
	label = strings.TrimSpace(label)
	return label != "" && strings.EqualFold(strings.TrimSpace(answer), label)
}

func groundedCause(c Case, d domain.Decision, targets map[string]string, resolve func(string) (string, bool)) bool {
	abstained := CauseMatches(d.Answer, "unknown")
	refs := d.EvidenceRefs
	for _, h := range d.Hypotheses {
		if abstained && strings.EqualFold(h.Status, "VERIFIED") {
			return false
		}
		if CauseMatches(h.Statement, d.Answer) || CauseMatches(h.ID, d.Answer) {
			if !strings.EqualFold(h.Status, "VERIFIED") || len(h.Refutes) > 0 {
				return false
			}
			refs = append(refs, h.Supports...)
		}
	}
	if abstained {
		return true
	}
	if c.ServiceID == "" || c.ServiceID == "unknown" {
		return false
	}
	for _, raw := range refs {
		if ref, ok := resolve(raw); ok && targets[ref] == c.ServiceID {
			return true
		}
	}
	return false
}
