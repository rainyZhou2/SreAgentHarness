package orchestration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	"go-sre-harness/internal/admission"
	"go-sre-harness/internal/alerting"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
)

func (in *Ingestor) Ingest(ctx context.Context, env eventing.Envelope) (eventing.Record, bool, error) {
	return in.Accept(ctx, env, false)
}

func (in *Ingestor) Accept(ctx context.Context, env eventing.Envelope, async bool) (eventing.Record, bool, error) {
	if env.Trigger || env.PayloadStored || strings.HasPrefix(env.Source, triggerSource) {
		return eventing.Record{}, false, fmt.Errorf("%w: reserved event metadata", eventing.ErrInvalid)
	}
	return in.accept(ctx, env, async && in.Inbox.AllowsAsync(env.Source))
}

func (in *Ingestor) intakeOptions(env eventing.Envelope) cpsql.EventAdmission {
	return cpsql.EventAdmission{Tenant: in.Inbox.Tenant, Source: in.Sources[env.Source].Intake,
		RoutingVersion: in.Router.VersionFor(env), CompressPayload: in.Inbox.CompressPayloads}
}

func (in *Ingestor) accept(ctx context.Context, env eventing.Envelope, async bool) (eventing.Record, bool, error) {
	now := in.Clock.Now()
	if err := env.Normalize(now); err != nil {
		return eventing.Record{}, false, err
	}
	opts := in.intakeOptions(env)
	if !async {
		opts.Owner = cpkit.NewID()
	}
	if max := in.Inbox.OffloadBytes; max > 0 && len(env.Payload) > max && env.PayloadRef == "" {
		var err error
		opts.Digest, err = env.CanonicalDigest()
		if err != nil {
			return eventing.Record{}, false, err
		}
		opts.OffloadedBytes = len(env.Payload)
		if err = in.offload(ctx, &env); err != nil {
			return eventing.Record{}, false, err
		}
	}
	var rec eventing.Record
	var created bool
	err := admission.Run(ctx, admission.Event, func(ctx context.Context) error {
		var err error
		rec, created, err = in.Store.AdmitEvent(ctx, env, now, opts)
		return err
	})
	if err != nil {
		switch {
		case errors.Is(err, eventing.ErrConflict):
			in.Metrics.event("conflict")
			in.log().Warn("event id conflict", "tenant", env.TenantID, "source", env.Source)
		case errors.Is(err, eventing.ErrOverloaded):
			in.Metrics.event("overloaded")
		}
		return eventing.Record{}, false, err
	}
	if !created {
		in.Metrics.event("duplicate")
		return rec, false, nil
	}
	if async {
		in.Metrics.event("accepted")
		return rec, created, nil
	}
	if err := in.processClaim(ctx, rec, nil); err != nil {
		in.log().Warn("event routing incomplete", "inbox_id", rec.InboxID, "reason", failureClass(err))
	}
	got, err := in.Store.GetEvent(ctx, env.TenantID, rec.InboxID)
	if err != nil {
		return eventing.Record{}, false, err
	}
	return got, created, nil
}

func (in *Ingestor) offload(ctx context.Context, e *eventing.Envelope) error {
	if in.Artifacts == nil {
		return admission.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	ref, digest, err := in.Artifacts.Put(ctx, e.TenantID, "event", e.Payload)
	if err != nil {
		return fmt.Errorf("store event payload: %w", err)
	}
	if ref == "" || digest != e.PayloadHash {
		return errors.New("stored event digest mismatch")
	}
	body, err := in.Artifacts.Get(ctx, e.TenantID, ref)
	if err != nil {
		return fmt.Errorf("verify event payload: %w", err)
	}
	if !bytes.Equal(body, e.Payload) {
		return errors.New("stored event payload mismatch")
	}
	e.Payload, e.PayloadRef, e.PayloadStored = nil, ref, true
	return nil
}

func (in *Ingestor) Process(ctx context.Context, rec eventing.Record) error {
	if version := in.Router.VersionFor(rec.Envelope); rec.State == eventing.StateFailed && rec.LastError == "invalid_routing" && version != rec.RoutingVersion {
		if err := in.Store.ReplanFailedEvent(ctx, rec, version); err != nil {
			return err
		}
	}
	claimed, ok, err := in.Store.ClaimEvent(ctx, rec.Envelope.TenantID, rec.InboxID, cpkit.NewID())
	if err != nil || !ok {
		return err
	}
	return in.processClaim(ctx, claimed, nil)
}

func (in *Ingestor) prepare(ctx context.Context, rec *eventing.Record) ([]string, error) {
	e := &rec.Envelope
	if e.PayloadStored {
		if in.Artifacts == nil {
			return nil, admission.ErrUnavailable
		}
		payload, err := in.Artifacts.Get(ctx, e.TenantID, e.PayloadRef)
		if err != nil {
			return nil, fmt.Errorf("load event payload: %w", err)
		}
		if len(payload) > eventing.MaxPayloadBytes || cpkit.HashBytes(payload) != e.PayloadHash {
			return nil, errors.New("event payload integrity failure")
		}
		e.Payload = payload
	}
	if in.Neighbors == nil || e.Trigger || e.Expired(in.Clock.Now()) || !in.Sources[e.Source].AllowsType(e.Type) {
		return nil, nil
	}
	rule, ok := in.Router.Route(e)
	if ok && (rule.Action == eventing.ActionIgnore || rule.Action == eventing.ActionCreate && e.Type != alerting.EventResolved && !in.Sources[e.Source].Late(e, in.Clock.Now())) {
		return nil, nil
	}
	neighbors, err := in.Neighbors(ctx, e.TenantID, e.SubjectRef)
	if err != nil {
		return nil, fmt.Errorf("load event topology: %w", err)
	}
	return neighbors, nil
}

func failureClass(err error) string {
	switch {
	case errors.Is(err, eventing.ErrRuleChanged):
		return "routing_version_mismatch"
	case errors.Is(err, work.ErrLeaseLost):
		return "lease_lost"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, eventing.ErrInvalid), errors.Is(err, eventing.ErrRule), errors.Is(err, work.ErrInvalid):
		return "invalid_routing"
	default:
		return "routing_failed"
	}
}

func (in *Ingestor) processClaim(ctx context.Context, rec eventing.Record, firstRead *claimTopology) error {
	start := time.Now()
	ctx, sp := obs.Tracer().Start(ctx, "event.correlate", trace.WithAttributes(attribute.String("event.inbox_id", rec.InboxID),
		attribute.String("event.type", rec.Envelope.Type), attribute.String("event.source", rec.Envelope.Source)))
	defer sp.End()
	op, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var neighbors []string
	var err error
	if firstRead != nil {
		neighbors, err = firstRead.neighbors, firstRead.err
	} else {
		neighbors, err = in.prepare(op, &rec)
	}
	var projection *alerting.Projection
	if err == nil && rec.RoutingVersion != "" && rec.RoutingVersion != in.Router.VersionFor(rec.Envelope) {
		err = eventing.ErrRuleChanged
	}
	if e := rec.Envelope; err == nil && alerting.SupportedEvent(e) && !e.Trigger && !e.Expired(in.Clock.Now()) && in.Sources[e.Source].AllowsType(e.Type) {
		input, inputErr := alerting.NewInput(e, rec.InboxID, in.AlertPolicy)
		if inputErr != nil {
			err = inputErr
		} else {
			var fact alerting.Projection
			fact, err = in.Store.ProjectClaimAlert(op, rec, input)
			projection = &fact
		}
	}
	var d eventing.Decision
	if err == nil {
		err = in.Store.CompleteEvent(op, rec, func(store *cpsql.Store) (eventing.Decision, string, error) {
			scoped := *in
			scoped.Store = store
			scoped.Neighbors = nil
			if in.Changes != nil {
				if in.Changes != in.Store {
					return d, "", errors.New("change ledger must share the event transaction")
				}
				scoped.Changes = store
			}
			d = eventing.Decision{TenantID: rec.Envelope.TenantID, InboxID: rec.InboxID, Basis: "none"}
			if rec.RoutingVersion != "" && rec.RoutingVersion != scoped.Router.VersionFor(rec.Envelope) {
				return d, "", eventing.ErrRuleChanged
			}
			wid, decision, state, err := scoped.route(op, rec, &d, neighbors, projection)
			d.WorkID, d.Decision, d.At = wid, decision, in.Clock.Now()
			if d.WorkID == "" && d.Basis == "deterministic" {
				d.Basis = "none"
			}
			return d, state, err
		})
	}
	if err != nil {
		in.Metrics.event("failed")
		in.Metrics.correlated("failed", time.Since(start))
		if errors.Is(err, work.ErrLeaseLost) || ctx.Err() != nil {
			return err
		}
		maxAttempts := in.MaxAttempts
		if maxAttempts <= 0 {
			maxAttempts = 5
		}
		base := time.Second << min(max(rec.Attempts, 0), 8)
		retry := base + rand.N(base/2)
		cleanup, stop := context.WithTimeout(ctx, 3*time.Second)
		defer stop()
		failErr := in.Store.FailEvent(cleanup, rec, maxAttempts, retry, failureClass(err))
		if failErr == nil && rec.Attempts+1 >= maxAttempts {
			in.Metrics.event("dead")
			in.log().Error("event dead letter", "inbox_id", rec.InboxID, "reason", failureClass(err))
		}
		return errors.Join(err, failErr)
	}
	if d.WorkID != "" {
		sp.SetAttributes(attribute.String("work_id", d.WorkID))
	}
	sp.SetAttributes(attribute.String("event.decision", d.Decision))
	in.recordDecision(d, time.Since(start))
	return nil
}

func (in *Ingestor) recordDecision(d eventing.Decision, elapsed time.Duration) {
	if d.Decision == cpsql.CorrCreated {
		in.log().Info("work created from event", "tenant", d.TenantID, "work_id", d.WorkID, "rule", d.RuleName, "inbox_id", d.InboxID)
	}
	in.Metrics.event(metricDecision(d.Decision))
	in.Metrics.correlated(metricDecision(d.Decision), elapsed)
	in.Metrics.decision(d.Basis)
}

func (in *Ingestor) Sweep(ctx context.Context, age time.Duration, limit int) (int, error) {
	if limit <= 0 {
		limit = 64
	}
	return in.sweep(ctx, cpkit.NewID(), age, min(limit, 500), min(limit, in.Inbox.CorrelationLimit()))
}

func (in *Ingestor) sweep(ctx context.Context, owner string, age time.Duration, limit, freshLimit int) (int, error) {
	ctx, finish := context.WithTimeout(ctx, cpsql.InboxLease)
	defer finish()
	if in.Inbox.Async && age == 0 && freshLimit >= 2 {
		start := time.Now()
		op, stop := context.WithTimeout(ctx, 5*time.Second)
		decisions, handled, err := in.Store.TryCorrelateFresh(op, freshLimit, in.planFresh)
		stop()
		if err != nil {
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			in.Metrics.event("batch_fallback")
			in.log().Warn("event batch returning to leased claims", "reason", failureClass(err))
		} else if handled {
			if len(decisions) > 0 {
				_, span := obs.Tracer().Start(ctx, "event.correlate.work", trace.WithTimestamp(start), trace.WithAttributes(
					attribute.Int("event.count", len(decisions)), attribute.String("work_id", decisions[0].WorkID), attribute.Bool("event.single_write", true)))
				in.observeBatch(decisions, "work", start)
				span.End()
			}
			return len(decisions), nil
		}
	}
	claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	recs, err := in.Store.ClaimEvents(claimCtx, owner, cpsql.InboxLease, age, limit)
	cancel()
	if err != nil {
		return 0, err
	}
	n := 0
	var failures []error
	for len(recs) > 0 {
		if ctx.Err() != nil {
			return n, errors.Join(append(failures, ctx.Err())...)
		}
		size, rule := in.batchPrefix(recs[:min(len(recs), eventing.MaxBatch)])
		batch := recs[:size]
		recs = recs[size:]
		var read *claimTopology
		if size > 1 {
			done, firstRead, err := in.completeBatch(ctx, batch, rule)
			if done {
				n += size
				continue
			}
			read = firstRead
			if err != nil && ctx.Err() == nil {
				in.Metrics.event("batch_fallback")
				in.log().Warn("event batch returning to individual claims", "reason", failureClass(err))
			}
		}
		for _, r := range batch {
			if ctx.Err() != nil {
				return n, errors.Join(append(failures, ctx.Err())...)
			}
			err := in.processClaim(ctx, r, read)
			read = nil
			if err != nil {
				failures = append(failures, fmt.Errorf("route inbox %s: %w", r.InboxID, err))
				continue
			}
			n++
		}
	}
	return n, errors.Join(failures...)
}

func inboxSweepDelay(workers, limit, processed int) time.Duration {
	const interval = 5 * time.Millisecond
	if processed >= limit {
		return 0
	}
	if limit > 1 && processed*2 < limit {
		return interval * time.Duration(min(5, workers))
	}
	return interval
}

func (in *Ingestor) RunInbox(ctx context.Context) error {
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return in.auditInbox(ctx) })
	freshLimit := in.Inbox.CorrelationLimit()
	drainAt := eventing.MaxBatch
	if freshLimit > 1 {
		drainAt = min(freshLimit, drainAt)
	}
	workers := min(32, max(1, in.Inbox.Workers))
	pollers := 1
	if in.Inbox.Async && freshLimit > 1 {
		pollers = workers
	}
	for range workers {
		group.Go(func() error {
			owner := cpkit.NewID()
			for ctx.Err() == nil {
				n, err := in.sweep(ctx, owner, 0, eventing.MaxBatch, freshLimit)
				if ctx.Err() != nil {
					return nil
				}
				delay := inboxSweepDelay(pollers, drainAt, n)
				if err != nil {
					in.log().Warn("event inbox sweep", "reason", failureClass(err))
					delay = time.Second
				} else if delay == 0 {
					continue
				}
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return nil
				case <-timer.C:
				}
			}
			return nil
		})
	}
	return group.Wait()
}

func (in *Ingestor) Replay(ctx context.Context, rec eventing.Record) error {
	if rec.State != eventing.StateDead {
		return work.ErrVersionConflict
	}
	return in.Store.ReplayEvent(ctx, rec.Envelope.TenantID, rec.InboxID, in.Router.VersionFor(rec.Envelope))
}

func (in *Ingestor) auditInbox(ctx context.Context) error {
	const pageGap, cycleGap = 50 * time.Millisecond, time.Minute
	cursor := ""
	for ctx.Err() == nil {
		pageCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		result, claimed, err := in.Store.ScheduledInboxAudit(pageCtx, cursor, 500, pageGap, cycleGap)
		cancel()
		delay := time.Second
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			in.Metrics.event("audit_failed")
			in.log().Warn("event consistency check failed", "reason", failureClass(err))
		} else if claimed {
			if result.MissingDecision+result.MissingWake+result.MissingWork > 0 {
				in.Metrics.event("audit_mismatch")
				in.log().Error("event receipts inconsistent", "missing_decisions", result.MissingDecision, "missing_work", result.MissingWork, "missing_wake", result.MissingWake, "after", result.After)
			}
			cursor = result.Next
			if cursor == "" {
				delay = cycleGap
			} else {
				delay = pageGap
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}
