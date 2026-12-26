package duty

import (
	"maps"
	"slices"
	"time"

	"go-sre-harness/internal/cpkit"
)

type Impact struct {
	Affected       int64      `json:"affected"`
	Total          int64      `json:"total"`
	Region         string     `json:"region,omitempty"`
	Tier           string     `json:"customer_tier,omitempty"`
	FirstSymptomAt *time.Time `json:"first_symptom_at,omitempty"`
	DetectedAt     *time.Time `json:"detected_at,omitempty"`
}

type Assignment struct {
	Owner    string     `json:"owner"`
	Since    time.Time  `json:"since"`
	To       string     `json:"to,omitempty"`
	OfferID  string     `json:"offer_id,omitempty"`
	Deadline *time.Time `json:"deadline,omitempty"`
}

type State struct {
	Generation     int                   `json:"generation"`
	PolicyHash     string                `json:"policy_hash"`
	Severity       string                `json:"severity,omitempty"`
	Impact         *Impact               `json:"impact,omitempty"`
	MeasuredAt     *time.Time            `json:"measured_at,omitempty"`
	FirstSymptomAt *time.Time            `json:"first_symptom_at,omitempty"`
	DetectedAt     *time.Time            `json:"detected_at,omitempty"`
	AcknowledgedAt *time.Time            `json:"acknowledged_at,omitempty"`
	Roles          map[string]Assignment `json:"roles"`
	AckDue         *time.Time            `json:"ack_due,omitempty"`
	NextUpdate     *time.Time            `json:"next_update,omitempty"`
	EscalateTo     string                `json:"escalate_to"`
	Escalations    []string              `json:"escalations,omitempty"`
	Notice         *Notice               `json:"notice,omitempty"`
}

type Command struct {
	Operation  string     `json:"operation"`
	Generation int        `json:"generation"`
	Role       string     `json:"role,omitempty"`
	To         string     `json:"to,omitempty"`
	Ref        string     `json:"ref,omitempty"`
	Impact     *Impact    `json:"impact,omitempty"`
	NextUpdate *time.Time `json:"next_update,omitempty"`
	Resolution string     `json:"resolution,omitempty"`
	Template   string     `json:"template,omitempty"`
}

type Input struct {
	Claim string
	Command
	Actor                     string
	Now                       time.Time
	Approver, System, Revoked bool
	Attempt                   int
	Result                    string
}

type Event struct {
	Kind string `json:"kind"`
	Role string `json:"role,omitempty"`
	To   string `json:"to,omitempty"`
	Ref  string `json:"ref,omitempty"`
}

func (s State) Next() *time.Time {
	var next *time.Time
	add := func(t *time.Time) {
		if t != nil && (next == nil || t.Before(*next)) {
			next = t
		}
	}
	add(s.AckDue)
	add(s.NextUpdate)
	for _, r := range s.Roles {
		add(r.Deadline)
	}
	if s.Notice != nil {
		add(s.Notice.NextAt)
	}
	return next
}

func (s *State) Close() {
	s.AckDue = nil
	s.NextUpdate = nil
	for role, r := range s.Roles {
		s.Roles[role] = Assignment{Owner: r.Owner, Since: r.Since}
	}
	if n := s.Notice; n != nil && (n.Status == "draft" || n.NextAt != nil) {
		n.stop("cancelled")
	}
}

func (s *State) resolve(key string) {
	s.Escalations = slices.DeleteFunc(s.Escalations, func(v string) bool { return v == key })
}

func (s *State) expire(now time.Time) []Event {
	var events []Event
	expire := func(key string, deadline **time.Time) bool {
		if *deadline == nil || now.Before(**deadline) {
			return false
		}
		*deadline = nil
		if !slices.Contains(s.Escalations, key) {
			s.Escalations = append(s.Escalations, key)
		}
		events = append(events, Event{Kind: "escalated", Role: key, To: s.EscalateTo})
		return true
	}
	expire("ack", &s.AckDue)
	expire("update", &s.NextUpdate)
	for _, role := range []string{"commander", "operations", "communications"} {
		r := s.Roles[role]
		if expire(role, &r.Deadline) {
			events[len(events)-1].Ref = r.OfferID
			s.Roles[role] = Assignment{Owner: r.Owner, Since: r.Since}
		}
	}
	return events
}

func (s *State) Apply(p Policy, in Input) ([]Event, error) {
	if in.Generation != s.Generation || in.Now.IsZero() || s.Roles == nil {
		return nil, ErrConflict
	}
	if !in.System && (!valid(in.Actor) || in.Revoked) {
		return nil, ErrDenied
	}
	next := *s
	next.Roles = maps.Clone(s.Roles)
	next.Escalations = slices.Clone(s.Escalations)
	if s.Notice != nil {
		n := *s.Notice
		next.Notice = &n
	}
	events := next.expire(in.Now)
	event, err := next.apply(p, in)
	if err != nil {
		return nil, err
	}
	if event.Kind != "" {
		events = append(events, event)
	}
	if len(events) == 0 {
		return nil, ErrConflict
	}
	*s = next
	return events, nil
}

func (s *State) apply(p Policy, in Input) (Event, error) {
	if in.Operation == "tick" || in.Operation == "finish" {
		if !in.System {
			return Event{}, ErrDenied
		}
		return s.deliver(p, in)
	}
	// Reconciling a past send grants no new delivery authority.
	if in.System || in.Operation != "resolve_notice" && s.PolicyHash != cpkit.MustHash(p) {
		return Event{}, ErrDenied
	}
	commander := s.Roles["commander"].Owner == in.Actor
	communicator := s.Roles["communications"].Owner == in.Actor
	event := Event{Kind: in.Operation}
	switch in.Operation {
	case "measure":
		if !commander && s.Roles["operations"].Owner != in.Actor {
			return Event{}, ErrDenied
		}
		if in.Impact == nil {
			return Event{}, ErrInvalid
		}
		if err := s.Measure(p, *in.Impact, in.Now); err != nil {
			return Event{}, err
		}
	case "update":
		if !commander && !communicator {
			return Event{}, ErrDenied
		}
		next := in.NextUpdate
		if next == nil || !next.After(in.Now) || next.After(*after(in.Now, p.UpdateSeconds)) {
			return Event{}, ErrInvalid
		}
		s.NextUpdate = next
		s.resolve("update")
	case "claim", "offer", "accept", "withdraw":
		role := in.Role
		if role != "commander" && role != "operations" && role != "communications" {
			return Event{}, ErrInvalid
		}
		r := s.Roles[role]
		event.Role = role
		switch in.Operation {
		case "claim":
			if r.Owner != "" {
				return Event{}, ErrConflict
			}
			r = Assignment{Owner: in.Actor, Since: in.Now}
			if role == "commander" {
				s.AckDue = nil
				s.AcknowledgedAt = &in.Now
				s.resolve("ack")
			}
		case "offer":
			if r.Owner != in.Actor {
				return Event{}, ErrDenied
			}
			if !valid(in.To) || in.To == in.Actor {
				return Event{}, ErrInvalid
			}
			if r.To != "" {
				return Event{}, ErrConflict
			}
			r.To = in.To
			r.OfferID = cpkit.NewID()
			r.Deadline = after(in.Now, p.HandoffSeconds)
			event.To, event.Ref = r.To, r.OfferID
		case "accept", "withdraw":
			if r.OfferID == "" || in.Ref != r.OfferID {
				return Event{}, ErrConflict
			}
			if in.Operation == "accept" {
				if r.To != in.Actor {
					return Event{}, ErrDenied
				}
				r = Assignment{Owner: in.Actor, Since: in.Now}
				s.resolve(role)
			} else {
				if r.Owner != in.Actor {
					return Event{}, ErrDenied
				}
				r = Assignment{Owner: r.Owner, Since: r.Since}
			}
			event.Ref = in.Ref
		}
		s.Roles[role] = r
	case "draft", "publish", "retract", "resolve_notice":
		return s.publication(p, in, communicator || commander)
	default:
		return Event{}, ErrInvalid
	}
	return event, nil
}
