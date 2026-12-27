package orchestration

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

var (
	ErrLifecycleScope     = errors.New("no current lifecycle authority")
	ErrLifecyclePending   = errors.New("lifecycle measurement pending")
	ErrLifecycleTransient = errors.New("lifecycle observer temporarily unavailable")
)

type LifecycleGrant struct {
	Measure            string         `json:"measure,omitempty"`
	Environment        string         `json:"environment"`
	IncidentTemplate   string         `json:"incident_template"`
	IncidentVersion    int            `json:"incident_version"`
	CorrectionTemplate string         `json:"correction_template"`
	CorrectionVersion  int            `json:"correction_version"`
	Action             string         `json:"action"`
	ActionVersion      string         `json:"action_version"`
	Subject            string         `json:"subject"`
	Target             string         `json:"target"`
	Field              string         `json:"field"`
	IncidentBefore     string         `json:"incident_before"`
	IncidentAfter      string         `json:"incident_after"`
	CorrectionAfter    string         `json:"correction_after"`
	Objective          string         `json:"objective"`
	Owner              string         `json:"owner"`
	StableFor          cpkit.Duration `json:"stable_for"`
	DueAfter           cpkit.Duration `json:"due_after"`
}

type LifecycleRequest struct {
	Measure           string            `json:"measure,omitempty"`
	Tenant            string            `json:"tenant"`
	Actor             string            `json:"actor"`
	Environment       string            `json:"environment"`
	WorkID            string            `json:"work_id"`
	Generation        int               `json:"generation"`
	ActionID          string            `json:"action_id"`
	IntentHash        string            `json:"intent_hash"`
	Subject           string            `json:"subject"`
	Target            string            `json:"target"`
	TargetUID         string            `json:"target_uid"`
	Version           string            `json:"version"`
	Objective         string            `json:"objective"`
	Candidate         *action.FieldDiff `json:"candidate,omitempty"`
	Diff              action.FieldDiff  `json:"diff"`
	CreatedAt         time.Time         `json:"created_at"`
	DispatchedAt      time.Time         `json:"dispatched_at"`
	VerifiedAt        time.Time         `json:"verified_at"`
	VerificationStart time.Time         `json:"verification_start,omitzero"`
	IdempotencyKey    string            `json:"idempotency_key"`
	Fence             int64             `json:"fence"`
}

type BreachMeasurement struct {
	Measure    string    `json:"measure,omitempty"`
	Value      *float64  `json:"value,omitempty"`
	ObservedAt time.Time `json:"observed_at"`
	Ratio      float64   `json:"ratio"`
}

// The adapter must deduplicate each key durably, reject older fences and own
// cleanup independently of the worker. Replay polls one operation per action.
type LifecycleAdapter interface {
	Observe(context.Context, LifecycleRequest) (BreachMeasurement, error)
	Measure(context.Context, LifecycleRequest, TrialRequest) (TrialMeasurement, error)
	Replay(context.Context, LifecycleRequest) (FailbackSample, error)
}

type Lifecycle struct {
	service       *Service
	tenant, actor string
	grants        []LifecycleGrant
	adapter       LifecycleAdapter
}

func lifecycleName(v string) bool {
	return v != "" && len(v) <= 128 && strings.TrimSpace(v) == v && !strings.ContainsAny(v, "*\r\n\x00")
}

func (g LifecycleGrant) valid(s *Service) bool {
	for _, v := range []string{g.Owner, g.Objective, g.Field, g.Action, g.ActionVersion, g.IncidentTemplate, g.CorrectionTemplate, g.IncidentBefore, g.IncidentAfter, g.CorrectionAfter} {
		if !lifecycleName(v) {
			return false
		}
	}
	for _, ref := range []string{g.Subject, g.Target} {
		if n, err := cpkit.NormalizeRef(ref); err != nil || n != ref || strings.Contains(ref, "*") {
			return false
		}
	}
	inc, ok := s.Catalog.Get(g.IncidentTemplate)
	fix, found := s.Catalog.Get(g.CorrectionTemplate)
	if !found || !fix.RequireFailback || len(fix.Stages) == 0 {
		return false
	}
	verify := fix.Stages[len(fix.Stages)-1].Verify
	// A gap larger than the receipt freshness restarts stabilization indefinitely.
	if verify == nil || verify.RecheckEvery <= 0 || verify.RecheckEvery.D() >= min(g.StableFor.D()/2, time.Minute) {
		return false
	}
	return (g.Measure == "" || g.Measure == outcome.LatencyP95Seconds || g.Measure == outcome.RequestsPerSecond) && ok && inc.Kind == work.KindIncident && inc.RequireMachineSuccess && inc.Version == g.IncidentVersion &&
		fix.Kind == work.KindRequest && fix.Version == g.CorrectionVersion &&
		g.IncidentBefore != g.IncidentAfter && g.IncidentBefore != g.CorrectionAfter && g.IncidentAfter != g.CorrectionAfter &&
		proposalAllowed(inc, "", g.Action) && proposalAllowed(fix, "", g.Action) &&
		(g.Environment == "" || lifecycleName(g.Environment)) && g.StableFor > 0 && g.StableFor.D() < 10*time.Minute &&
		g.DueAfter > g.StableFor && g.DueAfter.D() <= 24*time.Hour &&
		slices.Contains(s.Actions.Allowed, g.Action) && slices.ContainsFunc(s.Actions.Scope, func(scope string) bool { return cpkit.RefMatches(scope, g.Target) })
}

func proposalAllowed(t work.Template, stage, name string) bool {
	return slices.ContainsFunc(t.Stages, func(s work.Stage) bool {
		return (stage == "" || s.ID == stage) && s.Type == work.StageAction && s.Action != nil && s.Action.FromProposal != "" && slices.Contains(s.Action.Allowed, name)
	})
}

func NewLifecycle(s *Service, tenant, actor string, grants []LifecycleGrant, adapter LifecycleAdapter) (*Lifecycle, error) {
	if s == nil || s.Store == nil || s.Actions == nil || s.Actions.DryRun || s.Catalog == nil || adapter == nil || !lifecycleName(tenant) || !lifecycleName(actor) || len(grants) == 0 || len(grants) > 256 {
		return nil, ErrLifecycleScope
	}
	seen := map[[9]string]bool{}
	for _, g := range grants {
		source := [9]string{g.Environment, g.IncidentTemplate, g.Action, g.ActionVersion, g.Subject, g.Target, g.Field, g.IncidentBefore, g.IncidentAfter}
		correction := [9]string{g.Environment, g.CorrectionTemplate, g.Action, g.ActionVersion, g.Subject, g.Target, g.Field, g.IncidentAfter, g.CorrectionAfter}
		if seen[source] || seen[correction] || !g.valid(s) {
			return nil, ErrLifecycleScope
		}
		seen[source], seen[correction] = true, true
	}
	return &Lifecycle{service: s, tenant: tenant, actor: actor, grants: slices.Clone(grants), adapter: adapter}, nil
}

func (l *Lifecycle) authorized(w work.Work, a action.Record) (LifecycleGrant, bool) {
	var zero LifecycleGrant
	if w.TenantID != l.tenant || w.Goal.Success == nil || w.Goal.Constraints.ProductionWrites != work.WritesApprovalRequired || !w.Template.RequireMachineSuccess ||
		!verifiedCorrection(w, a) || a.ID == "" || a.IntentHash == "" || a.TargetUID == "" || a.TargetVersion == "" || a.Approvals < 1 || a.BreakGlass != nil ||
		a.Risk != domain.RiskR1 && a.Risk != domain.RiskR2 || a.DispatchedAt == nil || a.DispatchedAt.Before(w.CreatedAt) || a.DispatchedAt.After(a.UpdatedAt) ||
		!a.ApprovalsSatisfied(a.Approvals, false, true, map[string]bool{l.actor: true}, *a.DispatchedAt) ||
		a.Preflight == nil || a.Preflight.Preview == nil || len(a.Preflight.Preview.Diffs) != 1 || a.Inspect == nil ||
		!slices.Contains(w.Goal.SubjectRefs, a.TargetRef) || a.StageID == "" || !proposalAllowed(w.Template, a.StageID, a.ActionName) {
		return zero, false
	}
	d := a.Preflight.Preview.Diffs[0]
	if !(FailbackSample{Diff: d, Version: a.Inspect.ObservedVersion}).verifiedChange(a) {
		return zero, false
	}
	now := l.service.Clock.Now()
	for _, g := range l.grants {
		if g.Action != a.ActionName || g.ActionVersion != a.ActionVersion || g.Target != a.TargetRef || g.Field != d.Field ||
			g.Subject != w.Goal.FailbackSubject() || g.Environment != w.Goal.Labels["environment"] {
			continue
		}
		switch w.Kind {
		case work.KindIncident:
			if d.Before != g.IncidentBefore || d.After != g.IncidentAfter || w.Template.ID != g.IncidentTemplate || w.Template.Version != g.IncidentVersion || w.Status != work.StatusSucceeded || w.ClosedAt == nil || !now.Before(w.ClosedAt.Add(g.DueAfter.D())) {
				continue
			}
			if o, ok := experimentObjective(w, g.Objective, g.Measure); ok && o.TargetRef == g.Subject {
				return g, true
			}
		case work.KindRequest:
			if d.Before == g.IncidentAfter && d.After == g.CorrectionAfter && w.Template.ID == g.CorrectionTemplate && w.Template.Version == g.CorrectionVersion && w.Template.RequireFailback && w.Status == work.StatusVerifying && w.IsImprovement() && !w.NeedsAssignment(now) && w.Goal.Labels["owner"] == g.Owner {
				return g, true
			}
		}
	}
	return zero, false
}
