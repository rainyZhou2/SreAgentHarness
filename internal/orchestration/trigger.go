package orchestration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/trigger"
	"go-sre-harness/internal/work"
)

const (
	triggerSource   = "trigger:"
	triggerTemplate = "trigger"
)

// TriggerWork uses the same occurrence key as CreateWork, so a crash between
// committing the Work and marking the inbox never needs a second binding.
func (in *Ingestor) TriggerWork(ctx context.Context, tenantID, eventID string) (string, bool, error) {
	w, err := in.Store.WorkByIdempotencyKey(ctx, tenantID, "event:"+eventID)
	if errors.Is(err, work.ErrNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if w.Template.ID != triggerTemplate || w.SourceEvent == "" {
		return "", false, work.ErrIdempotencyConflict
	}
	return w.ID, w.Status.Terminal(), nil
}

func triggerSubjects(e trigger.Event) []string {
	var refs []string
	for _, service := range e.Context.Services {
		if !strings.Contains(service, "://") {
			service = "service://" + service
		}
		if ref, err := cpkit.NormalizeRef(service); err == nil {
			refs = append(refs, ref)
		}
	}
	if len(refs) == 0 {
		refs = []string{"trigger://" + e.Name}
	}
	return refs
}

// IngestTrigger is the only ingress for rendered, operator-owned trigger instructions.
func (in *Ingestor) IngestTrigger(ctx context.Context, e trigger.Event) (eventing.Record, bool, error) {
	payload, err := json.Marshal(e)
	if err != nil {
		return eventing.Record{}, false, err
	}
	typ := "trigger.webhook"
	if e.Scheduled {
		typ = "trigger.schedule"
	} else if e.Resolved {
		typ = "trigger.resolved"
	}
	env := eventing.Envelope{ID: e.ID, TenantID: e.TenantID, Source: triggerSource + e.Name, Type: typ, Trigger: true,
		SubjectRef: triggerSubjects(e)[0], DedupKey: e.DedupKey, OccurredAt: e.Context.ReceivedAt, ObservedAt: e.Context.ReceivedAt,
		CorrelationID: cpkit.Truncate(e.Context.Incident, eventing.MaxIDLen), Labels: map[string]string{"trigger": e.Name}, Payload: payload}
	// Scheduled occurrences keep the originally rendered instruction when configuration changes.
	if e.Scheduled {
		if got, err := in.Store.GetEventByKey(ctx, env.TenantID, env.Source, env.ID); err == nil {
			return got, false, nil
		} else if !errors.Is(err, work.ErrNotFound) {
			return eventing.Record{}, false, err
		}
	}
	return in.accept(ctx, env, false)
}

func (in *Ingestor) routeTrigger(ctx context.Context, rec eventing.Record, dec *eventing.Decision) (string, string, string, error) {
	env := rec.Envelope
	var e trigger.Event
	if err := json.Unmarshal(env.Payload, &e); err != nil {
		return "", "", "", fmt.Errorf("decode trigger input: %w", err)
	}
	if e.ID != env.ID || e.TenantID != env.TenantID || triggerSource+e.Name != env.Source || e.Context.Source != env.Source || e.Resolved && e.AttachTo == "" {
		return "", "", "", fmt.Errorf("%w: inconsistent trigger input", eventing.ErrInvalid)
	}
	dec.Basis, dec.RuleName, dec.GroupKey = "deterministic", env.Source, firstNonEmpty(env.DedupKey, e.ID)
	if _, err := in.fireWatches(ctx, rec); err != nil {
		return "", "", "", err
	}
	if e.AttachTo != "" {
		_, _, err := in.Store.AddEvidence(ctx, evidence.Record{TenantID: env.TenantID, WorkID: e.AttachTo,
			SourceType: evidence.SourceEvent, SourceRef: "inbox:" + rec.InboxID, SourceID: env.Source, ActorID: e.ActorID,
			Summary: env.Type + ": " + e.Content, CapturedAt: rec.ReceivedAt, Quality: evidence.QualityInjected})
		if err != nil {
			return "", "", "", err
		}
		if _, err := in.Store.WakeWorkQuiet(ctx, env.TenantID, e.AttachTo, in.Clock.Now()); err != nil {
			return "", "", "", err
		}
		return e.AttachTo, cpsql.CorrAttached, eventing.StateProcessed, nil
	}
	kind := work.KindGeneral
	if e.Scheduled {
		kind = work.KindRoutine
	}
	input := work.TriggerInput{ReceivedAt: e.Context.ReceivedAt, Window: e.Context.Window, Services: e.Context.Services,
		Incident: e.Context.Incident, Labels: e.Context.Labels, Source: env.Source}
	run := &work.RunSpec{Goal: "${goal.description}", ProfileID: e.Profile.ID, ProfileVersion: e.Profile.Version, Mode: e.Context.Mode, Trigger: &input}
	tpl := work.Template{ID: triggerTemplate, Version: 1, Kind: kind, Stages: []work.Stage{
		{ID: "execute", Type: work.StageRun, Run: run, OnFailure: work.OnFailFail},
		{ID: "confirm", Type: work.StageConfirm},
	}}
	w, _, err := in.Store.CreateWork(ctx, work.NewWork{
		TenantID: env.TenantID, Kind: kind, Title: cpkit.Truncate(e.Goal, work.MaxTitle), Template: tpl,
		Goal:        work.GoalSpec{Intent: env.Type, Description: e.Goal, SubjectRefs: triggerSubjects(e), Labels: env.Labels},
		SourceEvent: rec.InboxID, CorrelationID: env.CorrelationID, ActorType: "system", ActorID: e.ActorID,
		IdempotencyKey: "event:" + e.ID, Now: in.Clock.Now(),
	})
	if err != nil {
		return "", "", "", err
	}
	if w.SourceEvent != rec.InboxID {
		return "", "", "", work.ErrIdempotencyConflict
	}
	return w.ID, cpsql.CorrCreated, eventing.StateProcessed, nil
}
