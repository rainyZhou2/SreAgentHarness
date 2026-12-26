package duty

import (
	"time"

	"go-sre-harness/internal/cpkit"
)

const MaxAttempts = 4

type Notice struct {
	Claim    string     `json:"claim,omitempty"`
	ID       string     `json:"id"`
	Body     string     `json:"body"`
	Author   string     `json:"author"`
	Approver string     `json:"approver,omitempty"`
	Status   string     `json:"status"`
	Attempts int        `json:"attempts"`
	NextAt   *time.Time `json:"next_at,omitempty"`
}

// PendingReceipt covers the gap between dispatch and a definitive receipt,
// including the backoff period before a retry.
func (n *Notice) PendingReceipt() bool {
	return n != nil && (n.Status == "unknown" || n.Status == "sending" || n.Status == "queued" && n.Attempts > 0)
}

// An earlier attempt may have committed remotely even if a later attempt
// was rejected or withdrawn. Only a receipt can disambiguate that case.
func (n *Notice) stop(status string) {
	n.Status, n.NextAt, n.Claim = status, nil, ""
	if n.Attempts > 0 {
		n.Status = "unknown"
	}
}

func (s *State) publication(p Policy, in Input, editor bool) (Event, error) {
	n := s.Notice
	if in.Operation == "draft" {
		if !editor {
			return Event{}, ErrDenied
		}
		if n != nil && (n.NextAt != nil || n.Status == "unknown") {
			return Event{}, ErrConflict
		}
		// Never interpolate Work titles, identifiers, user input or evidence into a public message.
		var body string
		switch in.Template {
		case "investigating":
			body = "We are investigating a service disruption."
		case "mitigating":
			body = "We are working to reduce the impact of a service disruption."
		case "monitoring":
			body = "We are monitoring service health following mitigation."
		default:
			return Event{}, ErrInvalid
		}
		n = &Notice{ID: cpkit.NewID(), Body: body, Author: in.Actor, Status: "draft"}
		s.Notice = n
	} else {
		if n == nil || n.ID != in.Ref {
			return Event{}, ErrConflict
		}
		if in.Operation == "resolve_notice" {
			if !in.Approver || n.Author == in.Actor {
				return Event{}, ErrDenied
			}
			if n.Status != "unknown" {
				return Event{}, ErrConflict
			}
			switch in.Resolution {
			case "delivered", "failed":
				n.Status = in.Resolution
			default:
				return Event{}, ErrInvalid
			}
		} else if in.Operation == "retract" {
			if !editor && !in.Approver {
				return Event{}, ErrDenied
			}
			if n.Status != "draft" && n.Status != "queued" {
				return Event{}, ErrConflict
			}
			n.stop("cancelled")
		} else {
			if !in.Approver || n.Author == in.Actor || p.RelayURL == "" {
				return Event{}, ErrDenied
			}
			if n.Status != "draft" {
				return Event{}, ErrConflict
			}
			n.Status = "queued"
			n.Approver = in.Actor
			n.NextAt = &in.Now
		}
	}
	return Event{Kind: in.Operation, Ref: n.ID}, nil
}

func (s *State) deliver(p Policy, in Input) (Event, error) {
	n := s.Notice
	if n != nil && (n.ID == "" || n.Attempts < 0 || n.Attempts > MaxAttempts) {
		return Event{}, ErrInvalid
	}
	if in.Operation == "finish" {
		// Closure stops retries. A late positive receipt for the last attempt
		// can still settle uncertainty without reopening the Work.
		if n == nil || in.Ref != n.ID || in.Attempt != n.Attempts || in.Attempt < 1 ||
			(n.Status != "sending" && !(n.Status == "unknown" && in.Result == "delivered")) {
			return Event{}, ErrConflict
		}
		n.NextAt = nil
		n.Claim = ""
		switch in.Result {
		case "delivered", "failed":
			n.Status = in.Result
			if n.Status == "failed" && n.Attempts > 1 {
				n.Status = "unknown"
			}
		case "retry":
			n.Status = "unknown"
			if n.Attempts < MaxAttempts {
				n.Status = "queued"
				n.NextAt = after(in.Now, (1<<n.Attempts)+int(n.ID[len(n.ID)-1])%3)
			}
		default:
			return Event{}, ErrInvalid
		}
	} else {
		if n == nil || n.NextAt == nil || n.NextAt.After(in.Now) {
			return Event{}, nil
		}
		switch {
		case in.Revoked || p.RelayURL == "" || s.PolicyHash != cpkit.MustHash(p):
			n.stop("revoked")
		case n.Attempts >= MaxAttempts:
			n.stop("unknown")
		default:
			n.Attempts++
			n.Status = "sending"
			n.Claim = in.Claim
			n.NextAt = after(in.Now, 30)
		}
	}
	return Event{Kind: "notice_" + n.Status, Ref: n.ID}, nil
}
