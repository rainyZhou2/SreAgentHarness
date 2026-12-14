// Package runbook is the registry of operational runbooks (design §12.2).
// A runbook is metadata over a Work template: who owns it, what it applies
// to, which actions it may use, until when it is valid and when it was
// last rehearsed — plus its track record. It is not a second workflow
// engine: the stages are the template's, and every action still goes
// through the action runtime.
//
// The registry answers one question before a runbook is used for a
// production action: is this runbook fit to be trusted right now? An
// expired, unrehearsed or retired runbook still explains what to do; it no
// longer justifies doing it automatically.
package runbook

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
)

// Statuses.
const (
	Draft   = "DRAFT"
	Active  = "ACTIVE"
	Expired = "EXPIRED"
	Retired = "RETIRED"
	Revoked = "REVOKED"
)

// Spec is the operator-authored runbook.
type Spec struct {
	ID                 string     `json:"id"`
	Version            int        `json:"version"`
	Owner              string     `json:"owner"`
	AppliesTo          AppliesTo  `json:"applies_to"`
	Checks             Checks     `json:"checks,omitempty"`
	Safety             Safety     `json:"safety"`
	Lifecycle          Lifecycle  `json:"lifecycle"`
	Summary            string     `json:"summary,omitempty"`
	Redacted           bool       `json:"redacted,omitempty"`
	FaultFingerprints  []string   `json:"fault_fingerprints,omitempty"`
	EffectiveQueries   []string   `json:"effective_queries,omitempty"`
	Counterexamples    []string   `json:"counterexamples,omitempty"`
	VersionConstraints []string   `json:"version_constraints,omitempty"`
	ExpiresAt          *time.Time `json:"expires_at,omitempty"`
	RevokedReason      string     `json:"revoked_reason,omitempty"`
}

// AppliesTo scopes a runbook.
type AppliesTo struct {
	SubjectKinds         []string `json:"subject_kinds,omitempty"`
	AlertTypes           []string `json:"alert_types,omitempty"`
	Environments         []string `json:"environments,omitempty"`
	Services             []string `json:"services,omitempty"` // ref patterns
	RequiredCapabilities []string `json:"required_capabilities,omitempty"`
	CompatibleActions    []string `json:"compatible_actions,omitempty"`
}

// Checks name the conditions around the runbook (documentation and
// template wiring; the checks themselves are outcome specs and preflights).
type Checks struct {
	Preconditions  []string `json:"preconditions,omitempty"`
	Postconditions []string `json:"postconditions,omitempty"`
}

// Safety is how carefully a runbook must be used.
type Safety struct {
	AutoExecute   bool `json:"auto_execute"`
	HumanApproval bool `json:"human_approval"`
	// ExpireAfter is how long the runbook stays valid after its last
	// review or rehearsal (0: never expires).
	ExpireAfter cpkit.Duration `json:"expire_after,omitempty"`
	// RehearsalRequired: a production action needs a rehearsal within
	// ExpireAfter (or ever, when ExpireAfter is 0).
	RehearsalRequired bool `json:"rehearsal_required,omitempty"`
}

// Lifecycle ties the runbook to its template.
type Lifecycle struct {
	TemplateID      string `json:"template_id"`
	TemplateVersion int    `json:"template_version,omitempty"`
}

// Approval is one recorded review of a runbook.
type Approval struct {
	Approver string    `json:"approver"`
	Comment  string    `json:"comment,omitempty"`
	At       time.Time `json:"at"`
}

// Runbook is a stored runbook with its track record.
type Runbook struct {
	Spec
	TenantID        string     `json:"tenant_id"`
	Status          string     `json:"status"`
	LastRehearsedAt *time.Time `json:"last_rehearsed_at,omitempty"`
	Executions      int64      `json:"executions"`
	Successes       int64      `json:"successes"`
	// UnknownEffects counts executions that left an action effect unknown.
	UnknownEffects int64      `json:"unknown_effects"`
	Approvals      []Approval `json:"approvals,omitempty"`
	RowVersion     int64      `json:"row_version"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

// SuccessRate is successes over executions (0 when never executed).
func (r Runbook) SuccessRate() float64 {
	if r.Executions == 0 {
		return 0
	}
	return float64(r.Successes) / float64(r.Executions)
}

// Errors.
var (
	ErrInvalid         = errors.New("invalid runbook")
	ErrNotFound        = errors.New("runbook not found")
	ErrVersionConflict = errors.New("runbook version conflict")
)

var (
	idRe             = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,63}$`)
	versionRuleRe    = regexp.MustCompile(`^([a-z0-9][a-z0-9_.-]{0,63})(>=|<=|!=|=|>|<|~)([A-Za-z0-9_.+-]{1,64})$`)
	unredactedSecret = regexp.MustCompile(`(?i)(\bbearer\s+[A-Za-z0-9._~+/-]{8,}|\bsk-[A-Za-z0-9]{12,}|\bghp_[A-Za-z0-9]{12,}|\bAKIA[0-9A-Z]{12,}|(token|password|secret|api_key)\s*[:=]\s*[^\s"']{6,})`)
)

// Normalize validates a spec.
func (s *Spec) Normalize() error {
	bad := func(format string, a ...any) error {
		return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, a...))
	}
	if !idRe.MatchString(s.ID) {
		return bad("id %q", s.ID)
	}
	if s.Version <= 0 {
		s.Version = 1
	}
	if strings.TrimSpace(s.Owner) == "" || len(s.Owner) > 128 {
		return bad("owner is required")
	}
	if s.Lifecycle.TemplateID == "" {
		return bad("lifecycle.template_id is required")
	}
	if s.Safety.ExpireAfter < 0 || s.Safety.ExpireAfter.D() > 3*365*24*time.Hour {
		return bad("safety.expire_after is out of range")
	}
	if s.Safety.AutoExecute && s.Safety.HumanApproval {
		return bad("auto_execute and human_approval contradict each other")
	}
	for _, p := range s.AppliesTo.Services {
		if _, err := cpkit.NormalizeRef(strings.TrimSuffix(p, "/*")); err != nil {
			return bad("applies_to.services: %v", err)
		}
	}
	for _, l := range [][]string{s.AppliesTo.SubjectKinds, s.AppliesTo.AlertTypes, s.AppliesTo.Environments,
		s.AppliesTo.RequiredCapabilities, s.AppliesTo.CompatibleActions, s.AppliesTo.Services,
		s.FaultFingerprints, s.EffectiveQueries, s.Counterexamples, s.VersionConstraints} {
		if len(l) > 64 {
			return bad("too many entries in runbook list")
		}
	}
	for _, vc := range s.VersionConstraints {
		if !versionRuleRe.MatchString(vc) {
			return bad("version_constraints %q (want <component><op><version>)", vc)
		}
	}
	hasIndexed := len(s.FaultFingerprints) > 0 || len(s.EffectiveQueries) > 0 || len(s.Counterexamples) > 0
	if hasIndexed && !s.Redacted {
		return bad("indexed fault_fingerprints, effective_queries and counterexamples require redacted=true")
	}
	if unredactedSecret.MatchString(s.Summary) {
		return bad("summary contains unredacted secret material")
	}
	for _, list := range [][]string{s.FaultFingerprints, s.EffectiveQueries, s.Counterexamples} {
		for _, item := range list {
			if strings.TrimSpace(item) == "" || len(item) > 1000 {
				return bad("indexed knowledge entry must be 1..1000 chars")
			}
			if unredactedSecret.MatchString(item) {
				return bad("indexed knowledge entry contains unredacted secret material")
			}
		}
	}
	s.Summary = cpkit.Truncate(s.Summary, 2000)
	s.RevokedReason = cpkit.Truncate(strings.TrimSpace(s.RevokedReason), 500)
	return nil
}

// Applies reports whether the runbook covers a subject, alert type and
// environment (empty selectors match anything).
func (s Spec) Applies(subject, alertType, environment string) bool {
	in := func(list []string, v string) bool {
		if len(list) == 0 || v == "" {
			return true
		}
		for _, x := range list {
			if x == v || (strings.HasSuffix(x, ".*") && strings.HasPrefix(v, strings.TrimSuffix(x, "*"))) {
				return true
			}
		}
		return false
	}
	if !in(s.AppliesTo.SubjectKinds, cpkit.RefScheme(subject)) || !in(s.AppliesTo.AlertTypes, alertType) ||
		!in(s.AppliesTo.Environments, environment) {
		return false
	}
	if len(s.AppliesTo.Services) == 0 || subject == "" {
		return true
	}
	for _, p := range s.AppliesTo.Services {
		if cpkit.RefMatches(p, subject) {
			return true
		}
	}
	return false
}

// Problems lists why the runbook must not carry a production action now:
// not active, past its validity, never or too long ago rehearsed, or the
// action is not one it was written for. Nil means it is fit.
func (r Runbook) Problems(actionName string, now time.Time) []string {
	var out []string
	if r.Status != Active {
		msg := fmt.Sprintf("runbook %s@%d is %s", r.ID, r.Version, r.Status)
		if r.Status == Revoked && r.RevokedReason != "" {
			msg += ": " + r.RevokedReason
		}
		out = append(out, msg)
	}
	if r.ExpiresAt != nil && !r.ExpiresAt.After(now) {
		out = append(out, fmt.Sprintf("runbook %s@%d expired at %s", r.ID, r.Version, r.ExpiresAt.UTC().Format(time.RFC3339)))
	}
	if (len(r.FaultFingerprints) > 0 || len(r.EffectiveQueries) > 0 || len(r.Counterexamples) > 0) &&
		(!r.Redacted || len(r.Approvals) == 0) {
		out = append(out, fmt.Sprintf("runbook %s@%d indexed knowledge requires review approval and redaction", r.ID, r.Version))
	}
	exp := r.Safety.ExpireAfter.D()
	if exp > 0 {
		last := r.UpdatedAt
		if r.LastRehearsedAt != nil && r.LastRehearsedAt.After(last) {
			last = *r.LastRehearsedAt
		}
		for _, a := range r.Approvals {
			if a.At.After(last) {
				last = a.At
			}
		}
		if now.Sub(last) > exp {
			out = append(out, fmt.Sprintf("runbook %s@%d expired: last reviewed or rehearsed %s ago (limit %s)", r.ID, r.Version,
				now.Sub(last).Round(time.Hour), exp))
		}
	}
	if r.Safety.RehearsalRequired {
		switch {
		case r.LastRehearsedAt == nil:
			out = append(out, fmt.Sprintf("runbook %s@%d was never rehearsed", r.ID, r.Version))
		case exp > 0 && now.Sub(*r.LastRehearsedAt) > exp:
			out = append(out, fmt.Sprintf("runbook %s@%d was last rehearsed %s ago", r.ID, r.Version,
				now.Sub(*r.LastRehearsedAt).Round(time.Hour)))
		}
	}
	if actionName != "" && len(r.AppliesTo.CompatibleActions) > 0 {
		ok := false
		for _, a := range r.AppliesTo.CompatibleActions {
			ok = ok || a == actionName
		}
		if !ok {
			out = append(out, fmt.Sprintf("action %s is not one runbook %s was written for", actionName, r.ID))
		}
	}
	return out
}

// Result is how a runbook execution ended.
type Result struct {
	Succeeded     bool
	UnknownEffect bool
}

// Store is the persistence port (internal/store/cpsql).
type Store interface {
	// PutRunbook creates or CAS-updates a runbook version (expected 0:
	// create).
	PutRunbook(ctx context.Context, tenantID string, s Spec, status string, expected int64) (Runbook, error)
	// GetRunbook reads a version (0: the newest).
	GetRunbook(ctx context.Context, tenantID, id string, version int) (Runbook, error)
	ListRunbooks(ctx context.Context, tenantID string) ([]Runbook, error)
	// RecordRehearsal stamps a rehearsal and optionally an approval.
	RecordRehearsal(ctx context.Context, tenantID, id string, version int, at time.Time, approval *Approval) (Runbook, error)
	// RecordExecution adds one execution to the track record.
	RecordExecution(ctx context.Context, tenantID, id string, version int, r Result) error
}

// RecallQuery filters runbook retrieval by tenant, resource permission,
// review/redaction governance, version applicability and validity window.
type RecallQuery struct {
	TenantID        string
	Subject         string
	AlertType       string
	Environment     string
	Action          string
	Fingerprint     string
	Versions        map[string]string
	StrictVersions  bool
	RequireReviewed bool
	AllowsResource  func(string) bool
	Now             time.Time
}

// Permitted reports whether the caller's resource scope covers the runbook.
func (r Runbook) Permitted(querySubject string, allows func(string) bool) bool {
	if allows == nil {
		return true
	}
	if querySubject != "" && !allows(querySubject) {
		return false
	}
	for _, svc := range r.AppliesTo.Services {
		check := strings.TrimSuffix(svc, "/*")
		if !allows(svc) && !allows(check) {
			return false
		}
	}
	return true
}

// MatchesVersions checks every version constraint against known versions.
func (s Spec) MatchesVersions(versions map[string]string, strict bool) bool {
	for _, rule := range s.VersionConstraints {
		m := versionRuleRe.FindStringSubmatch(rule)
		if m == nil {
			return false
		}
		cur, known := versions[m[1]]
		if !known || cur == "" {
			if strict {
				return false
			}
			continue
		}
		if !satisfiesVersion(cur, m[2], m[3]) {
			return false
		}
	}
	return true
}

func satisfiesVersion(cur, op, want string) bool {
	cur = strings.TrimPrefix(cur, "v")
	want = strings.TrimPrefix(want, "v")
	if op == "~" {
		return strings.HasPrefix(cur, want)
	}
	cmp := compareDottedVersions(cur, want)
	switch op {
	case "=":
		return cmp == 0
	case "!=":
		return cmp != 0
	case ">=":
		return cmp >= 0
	case "<=":
		return cmp <= 0
	case ">":
		return cmp > 0
	case "<":
		return cmp < 0
	default:
		return false
	}
}

func compareDottedVersions(a, b string) int {
	split := func(r rune) bool { return r == '.' || r == '-' || r == '+' }
	as, bs := strings.FieldsFunc(a, split), strings.FieldsFunc(b, split)
	for i := 0; i < max(len(as), len(bs)); i++ {
		var x, y string
		if i < len(as) {
			x = as[i]
		}
		if i < len(bs) {
			y = bs[i]
		}
		xi, ex := strconv.Atoi(x)
		yi, ey := strconv.Atoi(y)
		switch {
		case ex == nil && ey == nil:
			if xi != yi {
				if xi < yi {
					return -1
				}
				return 1
			}
		case x != y:
			if x == "" {
				return -1
			}
			if y == "" {
				return 1
			}
			return strings.Compare(x, y)
		}
	}
	return 0
}

// Recall returns only active, non-expired, non-revoked, tenant-isolated and
// authorized runbooks matching the query, ranked by verified success rate.
func Recall(all []Runbook, q RecallQuery) []Runbook {
	now := q.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	var out []Runbook
	for _, r := range all {
		if q.TenantID != "" && r.TenantID != q.TenantID {
			continue
		}
		if r.Status != Active || len(r.Problems(q.Action, now)) > 0 {
			continue
		}
		if q.RequireReviewed && len(r.Approvals) == 0 {
			continue
		}
		if !r.Permitted(q.Subject, q.AllowsResource) {
			continue
		}
		if !r.Applies(q.Subject, q.AlertType, q.Environment) {
			continue
		}
		if !r.MatchesVersions(q.Versions, q.StrictVersions) {
			continue
		}
		if q.Fingerprint != "" && len(r.FaultFingerprints) > 0 {
			matched := false
			for _, fp := range r.FaultFingerprints {
				if fp == q.Fingerprint {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		out = append(out, r)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j].SuccessRate() > out[j-1].SuccessRate(); j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// Match returns the active runbooks that apply, best track record first.
func Match(all []Runbook, subject, alertType, environment string, now time.Time) []Runbook {
	return Recall(all, RecallQuery{Subject: subject, AlertType: alertType, Environment: environment, Now: now})
}
