// Package duty owns human incident coordination. It never changes an operational objective.
package duty

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"

	"go-sre-harness/internal/cpkit"
)

var (
	ErrInvalid  = errors.New("invalid incident duty command or missing service policy")
	ErrConflict = errors.New("incident duty has changed")
	ErrDenied   = errors.New("incident duty not authorized")
)

type Level struct {
	Name   string `json:"name"`
	MinBPS int64  `json:"min_affected_bps"`
}

type Policy struct {
	Tenant         string  `json:"tenant_id"`
	Subject        string  `json:"subject"`
	Levels         []Level `json:"levels"`
	AckSeconds     int     `json:"ack_seconds"`
	HandoffSeconds int     `json:"handoff_seconds"`
	UpdateSeconds  int     `json:"update_seconds"`
	EscalateTo     string  `json:"escalate_to"`
	SymptomSource  string  `json:"symptom_source,omitempty"`
	SymptomType    string  `json:"symptom_type,omitempty"`
	RelayURL       string  `json:"relay_url,omitempty"`
}

type Policies map[[2]string]Policy

func valid(s string) bool {
	return len(s) > 0 && len(s) <= 200 && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) < 0
}

func Compile(list []Policy) (Policies, error) {
	out := make(Policies, len(list))
	for i, p := range list {
		ref, err := cpkit.NormalizeRef(p.Subject)
		if err != nil || ref != p.Subject || strings.Contains(ref, "*") {
			return nil, fmt.Errorf("incident policy %d: expected an exact canonical subject", i)
		}
		key := [2]string{p.Tenant, p.Subject}
		_, exists := out[key]
		if exists || !valid(p.Tenant) || !valid(p.Subject) || !valid(p.EscalateTo) || len(p.Levels) == 0 || len(p.Levels) > 32 || p.Levels[0].MinBPS != 0 ||
			(p.SymptomSource != "" || p.SymptomType != "") && (!valid(p.SymptomSource) || !valid(p.SymptomType)) {
			return nil, fmt.Errorf("incident policy %d: invalid service identity, symptom or severity levels", i)
		}
		for _, v := range []int{p.AckSeconds, p.HandoffSeconds, p.UpdateSeconds} {
			if v < 1 || v > 86400*30 {
				return nil, fmt.Errorf("incident policy %d: invalid deadline", i)
			}
		}
		names := map[string]bool{}
		for j, l := range p.Levels {
			if !valid(l.Name) || names[l.Name] || l.MinBPS > 10000 || j > 0 && l.MinBPS <= p.Levels[j-1].MinBPS {
				return nil, fmt.Errorf("incident policy %d: invalid severity ladder", i)
			}
			names[l.Name] = true
		}
		p.Levels = slices.Clone(p.Levels)
		out[key] = p
	}
	return out, nil
}

func (ps Policies) Match(tenant string, subjects []string) (Policy, bool) {
	if len(subjects) == 1 {
		p, ok := ps[[2]string{tenant, subjects[0]}]
		return p, ok
	}
	var service string
	for _, ref := range subjects {
		if strings.HasPrefix(ref, "service://") {
			if service != "" {
				return Policy{}, false
			}
			service = ref
		} else if !strings.Contains(ref, "://") {
			return Policy{}, false
		}
	}
	p, ok := ps[[2]string{tenant, service}]
	return p, ok
}

type Signal struct {
	Source, Type           string
	OccurredAt, ReceivedAt time.Time
}

func Start(gen int, now time.Time, signal Signal, p Policy) State {
	s := State{Generation: gen, Roles: map[string]Assignment{}, AckDue: after(now, p.AckSeconds), NextUpdate: after(now, p.UpdateSeconds), EscalateTo: p.EscalateTo, PolicyHash: cpkit.MustHash(p)}
	if !signal.ReceivedAt.IsZero() && !signal.ReceivedAt.After(now) {
		s.DetectedAt = &signal.ReceivedAt
		if p.SymptomSource != "" && p.SymptomSource == signal.Source && p.SymptomType == signal.Type && !signal.OccurredAt.IsZero() && !signal.OccurredAt.After(signal.ReceivedAt) {
			s.FirstSymptomAt = &signal.OccurredAt
		}
	}
	return s
}

func after(now time.Time, seconds int) *time.Time {
	t := now.Add(time.Duration(seconds) * time.Second)
	return &t
}

func (s *State) Measure(p Policy, i Impact, now time.Time) error {
	if i.Total <= 0 || i.Total > 1e14 || i.Affected < 0 || i.Affected > i.Total ||
		(i.Region != "" && !valid(i.Region)) || (i.Tier != "" && !valid(i.Tier)) {
		return ErrInvalid
	}
	symptom, detected := s.FirstSymptomAt, s.DetectedAt
	if t := i.FirstSymptomAt; t != nil {
		if t.IsZero() || t.After(now) || symptom != nil && t.After(*symptom) {
			return ErrInvalid
		}
		symptom = t
	}
	if t := i.DetectedAt; t != nil {
		if t.IsZero() || t.After(now) || detected != nil && t.After(*detected) {
			return ErrInvalid
		}
		detected = t
	}
	if detected != nil && (symptom != nil && detected.Before(*symptom) || s.AcknowledgedAt != nil && detected.After(*s.AcknowledgedAt)) ||
		symptom != nil && s.AcknowledgedAt != nil && symptom.After(*s.AcknowledgedAt) {
		return ErrInvalid
	}
	s.FirstSymptomAt, s.DetectedAt = symptom, detected
	i.FirstSymptomAt, i.DetectedAt = symptom, detected
	s.Impact = &i
	s.MeasuredAt = &now
	for _, l := range p.Levels {
		if i.Affected*10000 >= i.Total*l.MinBPS {
			s.Severity = l.Name
		}
	}
	return nil
}

// Restart invalidates outstanding offers and grants. Only a replan of the same
// service keeps the people and impact history of the ongoing incident.
func Restart(prev *State, gen int, now time.Time, p Policy, reopen bool) State {
	next := Start(gen, now, Signal{}, p)
	if prev != nil && prev.PolicyHash == next.PolicyHash && prev.Notice.PendingReceipt() {
		unresolved := *prev.Notice
		unresolved.stop("unknown")
		next.Notice = &unresolved
	}
	if prev == nil || reopen || prev.PolicyHash != next.PolicyHash {
		return next
	}
	next.AckDue, next.NextUpdate = prev.AckDue, prev.NextUpdate
	next.AcknowledgedAt = prev.AcknowledgedAt
	next.Severity, next.Impact, next.MeasuredAt = prev.Severity, prev.Impact, prev.MeasuredAt
	next.FirstSymptomAt, next.DetectedAt = prev.FirstSymptomAt, prev.DetectedAt
	next.Escalations = slices.Clone(prev.Escalations)
	for role, a := range prev.Roles {
		next.Roles[role] = Assignment{Owner: a.Owner, Since: a.Since}
	}
	return next
}
