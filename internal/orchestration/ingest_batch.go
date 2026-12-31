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
	"go-sre-harness/internal/work"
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

// Only adjacent deliveries can share a transaction. Never move an event
// around an ordered transition or a different rule, source or subject.
func (in *Ingestor) batchPrefix(claims []eventing.Record) (int, eventing.Rule) {
	if len(claims) < 2 || in.Changes != nil && in.Changes != in.Store {
		return 1, eventing.Rule{}
	}
	first := claims[0]
	policy := in.Sources[first.Envelope.Source]
	rule, matched := in.Router.Route(&first.Envelope)
	version, group := eventing.UnmatchedVersion, ""
	if matched {
		if rule.Action == eventing.ActionIgnore || rule.Key == eventing.KeySymptom || rule.Lookback != 0 {
			return 1, rule
		}
		version, group = rule.Version(), rule.WorkGroup(&first.Envelope)
	}
	n := 0
	for _, claim := range claims[:min(len(claims), eventing.MaxBatch)] {
		e := claim.Envelope
		if e.Source != first.Envelope.Source || e.TenantID != first.Envelope.TenantID || e.SubjectRef != first.Envelope.SubjectRef ||
			e.PayloadStored || e.Trigger || e.ExpiresAt != nil || strings.HasPrefix(e.Source, triggerSource) ||
			!policy.AllowsType(e.Type) || alerting.SupportedEvent(e) || claim.CanonicalDigest == "" || claim.RoutingVersion != version {
			break
		}
		if _, change := impact.FromEvent(e); change {
			break
		}
		current, ok := in.Router.Route(&e)
		if matched != ok || matched && (current.Name != rule.Name || e.Type != first.Envelope.Type || rule.WorkGroup(&e) != group) {
			break
		}
		n++
	}
	return max(n, 1), rule
}

func (in *Ingestor) planFresh(records []eventing.Record) (cpsql.FreshCorrelation, bool, error) {
	size, rule := in.batchPrefix(records)
	if size != len(records) || size < 2 || rule.Action != eventing.ActionCreate {
		return cpsql.FreshCorrelation{}, false, nil
	}
	now := in.Clock.Now()
	create, ok, err := in.batchWork(records, rule, now)
	if !ok || create == nil {
		return cpsql.FreshCorrelation{}, false, err
	}
	return cpsql.FreshCorrelation{Rule: rule, Create: *create, Now: now}, true, nil
}

func (in *Ingestor) batchWork(records []eventing.Record, rule eventing.Rule, now time.Time) (*work.NewWork, bool, error) {
	policy := in.Sources[records[0].Envelope.Source]
	for i := range records {
		e := &records[i].Envelope
		if !policy.AllowsType(e.Type) || policy.Late(e, now) {
			return nil, false, nil
		}
	}
	if rule.Action != eventing.ActionCreate {
		return nil, true, nil
	}
	n, err := in.newWork(rule, records[0])
	if err != nil || n.Template.RequireMachineSuccess && n.Goal.Success == nil {
		return nil, false, err
	}
	return &n, true, nil
}

func (in *Ingestor) completeBatch(ctx context.Context, claims []eventing.Record, rule eventing.Rule) (bool, *claimTopology, error) {
	start := time.Now()
	op, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	route := "observations"
	if rule.Name != "" {
		route = "work"
	}
	op, span := obs.Tracer().Start(op, "event.correlate."+route, trace.WithAttributes(attribute.Int("event.count", len(claims))))
	defer span.End()
	first := claims[0]
	router := in.Router
	neighbors, err := in.prepare(op, &first)
	firstRead := &claimTopology{neighbors: neighbors, err: err}
	if err != nil || len(neighbors) != 0 {
		return false, firstRead, nil
	}
	if in.Router != router {
		return false, firstRead, eventing.ErrRuleChanged
	}
	now := in.Clock.Now()
	var decisions []eventing.Decision
	if rule.Name != "" {
		create, ok, planErr := in.batchWork(claims, rule, now)
		if !ok {
			return false, firstRead, planErr
		}
		decisions, err = in.Store.CompleteCorrelated(op, claims, rule, create, now)
		if err != nil || len(decisions) == 0 {
			return false, firstRead, err
		}
		if decisions[0].WorkID != "" {
			span.SetAttributes(attribute.String("work_id", decisions[0].WorkID))
		}
	} else {
		policy := in.Sources[first.Envelope.Source]
		decisions = make([]eventing.Decision, len(claims))
		for i, claim := range claims {
			d := eventing.Decision{TenantID: first.Envelope.TenantID, InboxID: claim.InboxID, Basis: "none", At: now, Late: policy.Late(&claim.Envelope, now)}
			d.Decision = noRuleDecision(&d)
			decisions[i] = d
		}
		if done, err := in.Store.CompleteIgnored(op, claims, decisions); !done || err != nil {
			return false, firstRead, err
		}
	}
	in.observeBatch(decisions, route, start)
	return true, nil, nil
}

func (in *Ingestor) observeBatch(decisions []eventing.Decision, route string, start time.Time) {
	if in.Metrics != nil {
		in.Metrics.batchSize.Observe(float64(len(decisions)), route)
	}
	for _, d := range decisions {
		in.recordDecision(d, time.Since(start))
	}
}
