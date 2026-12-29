package orchestration

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"go-sre-harness/internal/admission"
	"go-sre-harness/internal/alerting"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/impact"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/store/cpsql"
)

func (in *Ingestor) AcceptBatch(ctx context.Context, events []eventing.Envelope) ([]eventing.Admission, error) {
	if len(events) == 0 || len(events) > eventing.MaxBatch {
		return nil, eventing.ErrInvalid
	}
	tenant, source := events[0].TenantID, events[0].Source
	if strings.HasPrefix(source, triggerSource) || !in.Inbox.AllowsAsync(source) {
		return nil, eventing.ErrInvalid
	}
	now := in.Clock.Now()
	limits := in.Sources[source].Intake
	individual := limits.MaxConcurrent != 0 || in.Inbox.Tenant.MaxConcurrent != 0
	inputs := make([]cpsql.EventInput, len(events))
	for i, e := range events {
		if e.TenantID != tenant || e.Source != source || e.Trigger || e.PayloadStored {
			return nil, eventing.ErrInvalid
		}
		if err := e.Normalize(now); err != nil {
			return nil, err
		}
		if max := in.Inbox.OffloadBytes; max > 0 && len(e.Payload) > max && e.PayloadRef == "" {
			individual = true
		}
		inputs[i] = cpsql.EventInput{Envelope: e, Options: cpsql.EventAdmission{Tenant: in.Inbox.Tenant, Source: limits, RoutingVersion: in.Router.VersionFor(e)}}
	}
	var items []eventing.Admission
	if !individual {
		err := admission.Run(ctx, admission.Event, func(attempt context.Context) error {
			var err error
			items, err = in.Store.AdmitEvents(attempt, inputs, now)
			return err
		})
		if err == nil {
			for _, it := range items {
				switch {
				case errors.Is(it.Err, eventing.ErrConflict):
					in.Metrics.event("conflict")
					in.log().Warn("event id conflict", "tenant", tenant, "source", source)
				case it.Created:
					in.Metrics.event("accepted")
				default:
					in.Metrics.event("duplicate")
				}
			}
			return items, nil
		}
		if !errors.Is(err, eventing.ErrOverloaded) {
			return nil, err
		}
	}
	// After an atomic quota rollback, duplicates and events that fit the
	// remaining allowance can still be acknowledged in delivery order.
	items = make([]eventing.Admission, len(events))
	for i, e := range events {
		if err := ctx.Err(); err != nil {
			items[i].Err = err
			continue
		}
		items[i].Record, items[i].Created, items[i].Err = in.Accept(ctx, e, true)
	}
	return items, nil
}

func noRuleDecision(d *eventing.Decision) string {
	d.Reason = "no correlation rule matches"
	return "no_rule"
}

type claimTopology struct {
	neighbors []string
	err       error
}

func (in *Ingestor) completeObservations(ctx context.Context, claims []eventing.Record) (bool, *claimTopology, error) {
	if len(claims) < 2 || len(claims) > eventing.MaxBatch || in.Changes != nil && in.Changes != in.Store {
		return false, nil, nil
	}
	first := claims[0].Envelope
	policy := in.Sources[first.Source]
	for _, claim := range claims {
		e := claim.Envelope
		if e.Source != first.Source || e.TenantID != first.TenantID || e.SubjectRef != first.SubjectRef ||
			e.PayloadStored || e.Trigger || e.ExpiresAt != nil || strings.HasPrefix(e.Source, triggerSource) ||
			!policy.AllowsType(e.Type) || alerting.SupportedEvent(e) || claim.CanonicalDigest == "" ||
			claim.RoutingVersion != eventing.UnmatchedVersion || in.Router.VersionFor(e) != eventing.UnmatchedVersion {
			return false, nil, nil
		}
		if _, change := impact.FromEvent(e); change {
			return false, nil, nil
		}
	}
	start := time.Now()
	op, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	op, span := obs.Tracer().Start(op, "event.correlate.observations", trace.WithAttributes(attribute.Int("event.count", len(claims))))
	defer span.End()
	neighbors, err := in.prepare(op, &claims[0])
	firstRead := &claimTopology{neighbors: neighbors, err: err}
	if err != nil || len(neighbors) != 0 {
		return false, firstRead, nil
	}
	now := in.Clock.Now()
	decisions := make([]eventing.Decision, len(claims))
	for i, claim := range claims {
		d := eventing.Decision{TenantID: first.TenantID, InboxID: claim.InboxID, Basis: "none", At: now, Late: policy.Late(&claim.Envelope, now)}
		d.Decision = noRuleDecision(&d)
		decisions[i] = d
	}
	done, err := in.Store.CompleteIgnored(op, claims, decisions)
	if done {
		for _, d := range decisions {
			in.Metrics.event(d.Decision)
			in.Metrics.correlated(d.Decision, time.Since(start))
			in.Metrics.decision(d.Basis)
		}
	}
	return done, firstRead, err
}
