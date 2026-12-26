package orchestration

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/work"
)

type DutyStore interface {
	DueDuties(context.Context, time.Time, int) ([]work.Work, error)
	ApplyDuty(context.Context, work.Mutation, duty.Input) (work.Work, *duty.State, error)
}

type IncidentSender interface {
	Send(ctx context.Context, endpoint, id, body string) string
}

type DutyWorker struct {
	Store    DutyStore
	Policies duty.Policies
	Sender   IncidentSender
	Clock    cpkit.Clock
	Log      *slog.Logger
	Metrics  *Metrics
}

func (d *DutyWorker) Run(ctx context.Context) error {
	timer := time.NewTicker(2 * time.Second)
	defer timer.Stop()
	for {
		if err := d.Tick(ctx); err != nil && ctx.Err() == nil {
			d.Log.Warn("incident duty reconciliation failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}
	}
}

func (d *DutyWorker) Tick(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	candidates, err := d.Store.DueDuties(ctx, d.Clock.Now(), 50)
	if err != nil {
		return err
	}
	var failures []error
	for _, w := range candidates {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := d.process(ctx, w); err != nil && !errors.Is(err, work.ErrVersionConflict) && !errors.Is(err, duty.ErrConflict) {
			failures = append(failures, err)
			if d.Metrics != nil {
				d.Metrics.duties.Inc("error")
			}
		}
	}
	return errors.Join(failures...)
}

func (d *DutyWorker) process(ctx context.Context, w work.Work) error {
	claim := cpkit.NewID()
	m := work.Mutation{TenantID: w.TenantID, WorkID: w.ID, ExpectedVersion: w.Version, ActorType: "system", ActorID: "incident-duty", Now: d.Clock.Now()}
	live, state, err := d.Store.ApplyDuty(ctx, m, duty.Input{System: true, Claim: claim, Command: duty.Command{Operation: "tick", Generation: w.Generation}})
	if err != nil {
		return err
	}
	if d.Metrics != nil {
		d.Metrics.duties.Inc("processed")
	}
	n := state.Notice
	if n == nil || n.Status != "sending" || n.Claim != claim {
		return nil
	}
	p, ok := d.Policies.Match(live.TenantID, live.Goal.SubjectRefs)
	result := "failed"
	if ok && p.RelayURL != "" && state.PolicyHash == cpkit.MustHash(p) && d.Sender != nil {
		sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		result = d.Sender.Send(sendCtx, p.RelayURL, n.ID, n.Body)
		cancel()
	}
	// The generation, notice and attempt fence the receipt even if a concurrent
	// non-duty Work transition advanced the version while the relay was running.
	m.ExpectedVersion = 0
	m.Now = d.Clock.Now()
	_, done, err := d.Store.ApplyDuty(ctx, m, duty.Input{System: true, Attempt: n.Attempts, Result: result, Command: duty.Command{Operation: "finish", Ref: n.ID, Generation: w.Generation}})
	if err == nil && d.Metrics != nil {
		d.Metrics.duties.Inc(done.Notice.Status)
	}
	return err
}
