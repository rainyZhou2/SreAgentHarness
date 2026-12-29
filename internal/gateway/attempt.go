package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

func (g *Gateway) prepareSend(ctx context.Context, sc Scope, r Reservation, security *modelSecurity) error {
	reserveCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := g.ledger.ReserveModelAttempt(reserveCtx, sc, r)
	cancel()
	if err != nil {
		return err
	}
	code := ErrRejectedByPolicy
	if err = security.recheck(ctx); err == nil {
		code = ErrFenceLost
		claimCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		err = g.ledger.ClaimModelSend(claimCtx, sc, r.Attempt)
		stop()
		if err == nil {
			return nil
		}
	}
	// A lost commit acknowledgement can leave SENDING. Release only if the
	// ledger still proves no send right has been granted.
	if ge, ok := AsError(err); ok {
		code = ge.Code
	}
	release := newOutcome(r)
	release.ExpectedState = Held
	release.Result.Status = "FAILED"
	release.Result.ErrorCode = string(code)
	release.noCharge(NotSent)
	if recordErr := g.recordOutcome(ctx, sc, r, release); recordErr != nil {
		return errors.Join(recordErr, err)
	}
	return err
}

func (g *Gateway) attempt(ctx context.Context, sc Scope, rec RequestRecord, no int, cand Candidate, req Request, estimate int64, sink Sink, security *modelSecurity) (Response, error) {
	ep := cand.Endpoint
	prov, ok := g.provider(ep.ProviderID)
	if !ok {
		return Response{}, errf(ErrProviderUnavailable, false, "provider %q not configured", ep.ProviderID)
	}
	reason, err := json.Marshal(cand.Reason)
	if err != nil {
		return Response{}, err
	}
	att := AttemptRecord{ID: uuid.NewString(), ModelRequestID: rec.ID, AttemptNo: no, ProviderID: ep.ProviderID, EndpointID: ep.ID, ModelID: ep.ModelID, ModelVersion: ep.ModelVersion, RouteReason: reason}
	r, err := g.reservation(sc, rec, att, ep, estimate)
	if err != nil {
		return Response{}, err
	}
	if err := g.prepareSend(ctx, sc, r, security); err != nil {
		return Response{}, err
	}

	agg := NewAggregator(req.Tools)
	names := ToolNameMap(req.Tools)
	observed := false
	emit := func(ev Event) {
		observed = true
		ev.ModelRequestID, ev.AttemptNo = rec.ID, no
		if n, ok := names[ev.ToolName]; ok {
			ev.ToolName = n
		}
		agg.Add(ev)
		if sink != nil && ev.Type != EvToolCallComplete && ev.Type != EvToolCallDelta && ev.Type != EvCompleted {
			sink(ev)
		}
	}
	err = prov.Stream(ctx, ep, req, emit)
	var resp Response
	if err == nil {
		resp, err = agg.Result()
	}
	o := newOutcome(r)
	o.Result.ProviderRequestID = agg.resp.ProviderRequestID
	o.Result.TTFT = agg.TTFT()
	o.Result.FinishReason = agg.resp.FinishReason
	if err != nil {
		ge := classifyDelivery(ctx, err, observed)
		o.Result.Status, o.Result.ErrorCode = "FAILED", string(ge.Code)
		if ge.Delivery.noCharge() {
			o.noCharge(ge.Delivery)
		} else {
			o.Result.Status = "OUTCOME_UNKNOWN"
			if agg.finished && agg.reported {
				o.Result.Status = "FAILED"
			}
			if text := agg.text.String(); text != "" {
				fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				partial, _ := json.Marshal(struct {
					PartialText string `json:"partial_text"`
				}{text})
				ref, _, putErr := g.artifacts.Put(fctx, sc.TenantID, "model-response", partial)
				cancel()
				if putErr == nil {
					o.Result.ResponseRef = ref
				} else {
					g.log.Warn("store incomplete model text", "attempt", att.ID, "error", putErr)
				}
			}
		}
		switch ge.Code {
		case ErrRateLimited, ErrProviderUnavailable, ErrStreamInterrupted, ErrTimeoutBeforeSend, ErrTimeoutOutcomeUnknown:
			g.Breakers().Record(ep.ID, false, g.now())
		}
		err = ge
	} else {
		g.Breakers().Record(ep.ID, true, g.now())
		resp.ProviderID, resp.EndpointID, resp.AttemptID, resp.ModelRequestID = ep.ProviderID, ep.ID, att.ID, rec.ID
		if resp.ResolvedModel == "" {
			resp.ResolvedModel = ep.ModelID
		}
		o.Result.Status = "SUCCEEDED"
	}

	if agg.finished && agg.reported && agg.Usage() != (Usage{}) {
		usage := agg.Usage()
		cost, costErr := ep.Pricing.checkedCost(usage)
		if costErr != nil {
			err = errf(ErrAccounting, true, "invalid provider usage")
			o.Result.Status, o.Result.ErrorCode = "OUTCOME_UNKNOWN", string(ErrAccounting)
		} else if !ep.Pricing.known() || usage.CachedInputTokens > 0 && ep.Pricing.CachedInputPerMTok == 0 || usage.CacheWriteTokens > 0 && ep.Pricing.CacheWritePerMTok == 0 {
			o.Usage.Usage = &usage
			o.Result.Usage = usage
		} else {
			if ge, ok := AsError(err); ok {
				ge.Delivery = Accepted
			}
			o.Delivery = Accepted
			o.Usage.State, o.Usage.Usage, o.Usage.CostMicros = UsageReported, &usage, cost
			o.Result.Usage, o.Result.CostMicros = usage, cost
		}
	}
	if err == nil {
		resp.CostMicros = o.Result.CostMicros
		body, marshalErr := json.Marshal(resp)
		var ref string
		if marshalErr == nil {
			ref, _, marshalErr = g.artifacts.Put(ctx, sc.TenantID, "model-response", body)
		}
		if marshalErr != nil {
			err = errf(ErrStreamInterrupted, true, "store model response failed")
			o.Result.Status, o.Result.ErrorCode = "FAILED", string(ErrStreamInterrupted)
		} else {
			resp.respRef, o.Result.ResponseRef = ref, ref
		}
	}
	if recordErr := g.recordOutcome(ctx, sc, r, o); recordErr != nil {
		return Response{}, recordErr
	}
	if err != nil {
		return Response{}, err
	}
	return resp, nil
}

func publishCompleted(sink Sink, resp Response, no int) {
	if sink != nil {
		for i, c := range resp.ToolCalls {
			sink(Event{Type: EvToolCallComplete, Index: i, ToolCallID: c.ID, ToolName: c.Name, Args: c.Args, AttemptNo: no, ModelRequestID: resp.ModelRequestID})
		}
		sink(Event{Type: EvCompleted, FinishReason: resp.FinishReason, Usage: &resp.Usage, AttemptNo: no, ModelRequestID: resp.ModelRequestID})
	}
}

func newOutcome(r Reservation) ModelOutcome {
	a, u := r.Attempt, r.Estimate
	return ModelOutcome{Delivery: DeliveryUnknown, Result: AttemptResult{ID: a.ID, ModelRequestID: a.ModelRequestID, CostMicros: u.CostMicros},
		Usage: UsageRecord{ID: uuid.NewString(), AttemptID: a.ID, Revision: 2, SupersedesID: u.ID, State: UsageUnknown, PricingVersion: u.PricingVersion, CostMicros: u.CostMicros}}
}

func UnsentOnLeaseLoss(attempt, request, price string) ModelOutcome {
	o := newOutcome(Reservation{Attempt: AttemptRecord{ID: attempt, ModelRequestID: request}, Estimate: UsageRecord{PricingVersion: price}})
	o.ExpectedState = Held
	o.Result.Status = "FAILED"
	o.Result.ErrorCode = string(ErrFenceLost)
	o.noCharge(NotSent)
	return o
}

func (o *ModelOutcome) noCharge(d Delivery) {
	o.Delivery = d
	o.Usage.State, o.Usage.Usage, o.Usage.CostMicros = UsageReported, &Usage{}, 0
	o.Result.CostMicros = 0
}

func classifyDelivery(ctx context.Context, err error, observed bool) *Error {
	ge, ok := AsError(err)
	if ok && ge.Delivery.noCharge() && !ge.Sent && !observed {
		return ge
	}
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded):
		return errf(ErrTimeoutOutcomeUnknown, true, "deadline exceeded after send claim")
	case errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled):
		return errf(ErrCancelled, true, "model request cancelled")
	case ok:
		copy := *ge
		copy.Sent, copy.Delivery = true, DeliveryUnknown
		return &copy
	default:
		return errf(ErrStreamInterrupted, true, "provider stream interrupted")
	}
}
