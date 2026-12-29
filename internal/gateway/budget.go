package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

func ParseBudgetUSD(raw string) (float64, error) {
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || !ValidBudgetUSD(value) {
		return 0, errors.New("budget must be zero or a positive amount representable in micro-USD")
	}
	return value, nil
}

func ValidBudgetUSD(value float64) bool {
	return value == 0 || value*1e6 >= 1 && value*1e6 < math.MaxInt64
}

// BudgetLedger commits each transition before returning. No transaction spans provider I/O.
type BudgetLedger interface {
	ReserveModelAttempt(context.Context, Scope, Reservation) error
	ClaimModelSend(context.Context, Scope, AttemptRecord) error
	RecordModelOutcome(context.Context, Scope, ModelOutcome) error
}

type Reservation struct {
	Attempt       AttemptRecord
	Estimate      UsageRecord
	LogicalKey    string
	RequestDigest string
	PolicyRev     string
	DailyLimit    int64
	RunLimit      int64
}

type PreviousAttempt struct {
	ID        string
	RequestID string
	Digest    string
	State     HoldState
	Number    int
}

// Number is scoped to the logical call, across worker takeovers and route changes.
func (p PreviousAttempt) NextNumber(r Reservation) (int, error) {
	if p.ID == "" {
		return 1, nil
	}
	if p.ID == r.Attempt.ID && p.RequestID == r.Attempt.ModelRequestID && p.Digest == r.RequestDigest {
		return 0, nil
	}
	if p.State != Released || p.ID == r.Attempt.ID || p.Number >= math.MaxInt32 {
		return 0, errf(ErrDuplicateAttempt, true, "model attempt already recorded")
	}
	return p.Number + 1, nil
}

type HoldState string

const (
	Held     HoldState = "HELD"
	Sending  HoldState = "SENDING"
	Unknown  HoldState = "UNKNOWN"
	Released HoldState = "RELEASED"
	Settled  HoldState = "SETTLED"
)

type ModelOutcome struct {
	ExpectedState HoldState
	Result        AttemptResult
	Usage         UsageRecord
	Delivery      Delivery
}

type BudgetHold struct {
	State         HoldState
	Upper         int64
	Actual        int64
	Revision      int
	ReceiptDigest string
}

type Balance struct {
	Limit  int64
	Held   int64
	Spent  int64
	Frozen bool
}

func (b *Balance) Reserve(limit, amount, priorHeld int64) error {
	if limit != b.Limit || b.Frozen || limit < 0 || amount < 0 || priorHeld < 0 || b.Spent < 0 || b.Held < 0 {
		return errf(ErrBudgetExceeded, false, "model budget frozen or policy changed")
	}
	ceiling := limit
	if ceiling == 0 {
		ceiling = math.MaxInt64
	}
	left := ceiling - b.Spent
	if left < b.Held || left-b.Held < priorHeld || left-b.Held-priorHeld < amount {
		return errf(ErrBudgetExceeded, false, "model budget exhausted")
	}
	b.Held += amount
	return nil
}

func (r Reservation) Validate() error {
	a, u := r.Attempt, r.Estimate
	if a.ID == "" || a.ModelRequestID == "" || a.AttemptNo <= 0 || u.ID == "" || u.AttemptID != a.ID || u.State != UsageEstimated || u.Revision != 1 || u.Usage == nil || u.CostMicros < 0 || r.LogicalKey == "" || r.RequestDigest == "" || r.PolicyRev == "" || r.DailyLimit < 0 || r.RunLimit < 0 {
		return errors.New("invalid model reservation")
	}
	return nil
}

func (h BudgetHold) Next(o ModelOutcome) (BudgetHold, error) {
	u := o.Usage
	if o.Result.ID == "" || o.Result.ID != u.AttemptID || u.ID == "" || u.CostMicros < 0 || o.Result.CostMicros != u.CostMicros {
		return h, errors.New("invalid model outcome")
	}
	receipt := o
	receipt.Usage.ID = ""
	receipt.Usage.SupersedesID = ""
	receipt.Result.TTFT = 0
	digest := budgetDigest(receipt)
	if u.Revision == h.Revision && digest == h.ReceiptDigest {
		return h, nil
	}
	if o.ExpectedState != "" && h.State != o.ExpectedState {
		return h, errors.New("model send state changed")
	}
	if u.Revision != h.Revision+1 {
		return h, errors.New("conflicting model receipt revision")
	}
	next := h
	switch {
	case o.Delivery.noCharge() && (h.State == Held || h.State == Sending) && u.State == UsageReported && u.CostMicros == 0 && u.Usage != nil && *u.Usage == (Usage{}) && o.Result.Status != "SUCCEEDED":
		next.State = Released
	case h.State == Sending && o.Delivery == DeliveryUnknown && u.State == UsageUnknown && u.CostMicros == h.Upper:
		next.State = Unknown
	case h.State == Sending && o.Delivery == Accepted && u.State == UsageReported && u.Usage != nil:
		next.State = Settled
	case (h.State == Unknown || h.State == Sending || h.State == Settled) && u.State == UsageReconciled && o.Delivery == Accepted && o.Result.ProviderRequestID != "":
		next.State = Settled
	default:
		return h, errors.New("invalid model budget transition")
	}
	if next.State == Settled {
		next.Actual = u.CostMicros
	}
	next.Revision = u.Revision
	next.ReceiptDigest = digest
	return next, nil
}

func (b *Balance) Apply(prev, next BudgetHold) error {
	if prev == next || next.State == Unknown {
		return nil
	}
	if prev.State != Settled {
		if b.Held < prev.Upper {
			return errors.New("model budget hold underflow")
		}
		b.Held -= prev.Upper
	}
	if prev.Actual > b.Spent || math.MaxInt64-(b.Spent-prev.Actual) < next.Actual {
		return errors.New("model budget settlement overflow")
	}
	b.Spent = b.Spent - prev.Actual + next.Actual
	if next.Actual > next.Upper && b.Limit > 0 {
		b.Frozen = true
	}
	return nil
}

func budgetDigest(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

func (p Pricing) known() bool {
	switch strings.ToLower(strings.TrimSpace(p.Version)) {
	case "", "unknown", "self-hosted":
		return false
	}
	return p.InputPerMTok > 0 && p.OutputPerMTok > 0
}

func (g *Gateway) reservation(sc Scope, rec RequestRecord, att AttemptRecord, ep Endpoint, estimate int64) (Reservation, error) {
	dayLimit := g.admission.DailyBudgetMicros
	if b, ok := g.admission.TenantBudgetMicros[sc.TenantID]; ok {
		dayLimit = b
	}
	runLimit := g.admission.RunBudgetMicros
	if sc.RunBudgetMicros != 0 && (runLimit == 0 || sc.RunBudgetMicros < runLimit) {
		runLimit = sc.RunBudgetMicros
	}
	maxOut := rec.MaxOutputTokens
	if maxOut == 0 || ep.MaxOutput > 0 && maxOut > ep.MaxOutput {
		maxOut = ep.MaxOutput
	}
	if ep.ContextWindow > 0 && maxOut > 0 && ep.ContextWindow <= math.MaxInt64-maxOut {
		att.TokenUpper = ep.ContextWindow + maxOut
	}
	p := ep.Pricing
	if dayLimit < 0 || runLimit < 0 || maxOut < 0 {
		return Reservation{}, errf(ErrRejectedByPolicy, false, "invalid model budget or token cap")
	}
	if dayLimit > 0 || runLimit > 0 {
		if !p.known() || ep.ContextWindow <= 0 || maxOut <= 0 {
			return Reservation{}, errf(ErrRejectedByPolicy, false, "capped models require input and output prices and bounded token counts")
		}
		// The route estimate cannot bound provider-specific rendering. Reserve the full
		// input window at its highest rate, plus the enforced output cap.
		estimate = ep.ContextWindow
		p.InputPerMTok = max(p.InputPerMTok, p.CacheWritePerMTok, p.CachedInputPerMTok)
	}
	est := Usage{InputTokens: estimate, OutputTokens: maxOut}
	cost, err := p.checkedCost(est)
	if err != nil {
		return Reservation{}, errf(ErrRejectedByPolicy, false, "%v", err)
	}
	key := rec.ID
	if sc.StepID != "" && sc.RunID != "" {
		key = budgetDigest([]any{sc.TenantID, sc.RunID, sc.StepID, sc.Generation, sc.Purpose, sc.Ordinal})
	}
	return Reservation{Attempt: att, Estimate: UsageRecord{ID: uuid.NewString(), AttemptID: att.ID, Revision: 1, State: UsageEstimated, Usage: &est, CostMicros: cost, PricingVersion: ep.Pricing.Version},
		LogicalKey: key, RequestDigest: budgetDigest([]any{rec.RequestHash, ep, rec.MaxOutputTokens}), DailyLimit: dayLimit, RunLimit: runLimit, PolicyRev: fmt.Sprintf("%s@%d", rec.RoutePolicyID, rec.RoutePolicyVersion)}, nil
}

func (p Pricing) checkedCost(u Usage) (int64, error) {
	total := new(big.Rat)
	for _, c := range []struct {
		tokens int64
		rate   float64
	}{{u.InputTokens, p.InputPerMTok}, {u.OutputTokens, p.OutputPerMTok}, {u.CachedInputTokens, p.CachedInputPerMTok}, {u.CacheWriteTokens, p.CacheWritePerMTok}} {
		if c.tokens < 0 || c.rate < 0 || math.IsNaN(c.rate) || math.IsInf(c.rate, 0) {
			return 0, errors.New("invalid model usage or price")
		}
		if c.tokens == 0 || c.rate == 0 {
			continue
		}
		r, ok := new(big.Rat).SetString(strconv.FormatFloat(c.rate, 'g', -1, 64))
		if !ok {
			return 0, errors.New("invalid model rate")
		}
		total.Add(total, r.Mul(r, new(big.Rat).SetInt64(c.tokens)))
	}
	rounded, rem := new(big.Int).QuoRem(total.Num(), total.Denom(), new(big.Int))
	if rem.Sign() != 0 {
		rounded.Add(rounded, big.NewInt(1))
	}
	if !rounded.IsInt64() {
		return 0, errors.New("model charge overflow")
	}
	return rounded.Int64(), nil
}

func (g *Gateway) recordOutcome(ctx context.Context, sc Scope, r Reservation, o ModelOutcome) error {
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := g.ledger.RecordModelOutcome(fctx, sc, o); err != nil {
		g.log.Error("model accounting unresolved", "attempt", r.Attempt.ID, "error", err)
		return errf(ErrAccounting, true, "model accounting unresolved for attempt %s", r.Attempt.ID)
	}
	if o.Usage.CostMicros > r.Estimate.CostMicros && (r.DailyLimit > 0 || r.RunLimit > 0) {
		g.log.Error("model charge exceeded reservation", "attempt", r.Attempt.ID, "charge", o.Usage.CostMicros, "upper", r.Estimate.CostMicros)
	}
	return nil
}
