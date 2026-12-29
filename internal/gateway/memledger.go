package gateway

import (
	"context"
	"errors"
	"sync"
	"time"
)

// MemLedger is an in-memory Ledger for unit tests and single-process tools.
type MemLedger struct {
	mu       sync.Mutex
	recent   bool
	order    []string
	Requests map[string]*MemRequest
	Attempts []AttemptRecord
	Results  []AttemptResult
	Usage    []UsageRecord
	// FenceOK lets tests simulate a lost fence.
	FenceOK func(sc Scope) bool
}

type MemRequest struct {
	scope        Scope
	holds        map[string]BudgetHold
	reservations map[string]Reservation
	day          string
	Record       RequestRecord
	Result       *RequestResult
}

func NewMemLedger() *MemLedger { return &MemLedger{Requests: map[string]*MemRequest{}} }

const recentLedgerLimit = 256

// NewRecentLedger retains a bounded history per record type for offline calls.
// Its partial usage history is unsuitable for budget admission.
func NewRecentLedger() *MemLedger {
	m := NewMemLedger()
	m.recent = true
	return m
}

func appendRecord[T any](records []T, rec T, recent bool) []T {
	if recent && len(records) == recentLedgerLimit {
		clear(records[:1])
		records = records[1:]
	}
	return append(records, rec)
}

func (m *MemLedger) CreateModelRequest(_ context.Context, sc Scope, rec RequestRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.FenceOK != nil && !m.FenceOK(sc) {
		return &Error{Code: ErrFenceLost, Msg: "fence token no longer current"}
	}
	if m.recent && m.Requests[rec.ID] == nil {
		if len(m.order) == recentLedgerLimit {
			delete(m.Requests, m.order[0])
		}
		m.order = appendRecord(m.order, rec.ID, true)
	}
	m.Requests[rec.ID] = &MemRequest{Record: rec, scope: sc, holds: map[string]BudgetHold{}, reservations: map[string]Reservation{}, day: time.Now().UTC().Format(time.DateOnly)}
	return nil
}

func (m *MemLedger) StartModelAttempt(_ context.Context, _ Scope, rec AttemptRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Attempts = appendRecord(m.Attempts, rec, m.recent)
	return nil
}

func (m *MemLedger) AppendUsage(_ context.Context, _ string, rec UsageRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.recent && rec.Usage != nil {
		// A pointer to Response.Usage would retain the entire model response.
		usage := *rec.Usage
		rec.Usage = &usage
	}
	m.Usage = appendRecord(m.Usage, rec, m.recent)
	return nil
}

func (m *MemLedger) FinishModelAttempt(_ context.Context, _ Scope, rec AttemptResult) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Results = appendRecord(m.Results, rec, m.recent)
	return nil
}

func (m *MemLedger) FinishModelRequest(_ context.Context, _ Scope, rec RequestResult) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.Requests[rec.ID]; ok {
		r.Result = &rec
	}
	return nil
}

func (m *MemLedger) SpentMicros(_ context.Context, _ string, _ time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.recent {
		return 0, errors.ErrUnsupported
	}
	// effective = latest revision per attempt
	latest := map[string]UsageRecord{}
	for _, u := range m.Usage {
		if cur, ok := latest[u.AttemptID]; !ok || u.Revision > cur.Revision {
			latest[u.AttemptID] = u
		}
	}
	var total int64
	for _, u := range latest {
		total += u.CostMicros
	}
	return total, nil
}

// MemArtifacts is an in-memory Artifacts store.
type MemArtifacts struct {
	mu   sync.Mutex
	Data map[string][]byte
	n    int
}

func NewMemArtifacts() *MemArtifacts { return &MemArtifacts{Data: map[string][]byte{}} }

func (a *MemArtifacts) Put(_ context.Context, tenant, kind string, data []byte) (string, string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.n++
	ref := tenant + "/" + kind + "/" + time.Now().Format("150405.000000") + "-" + itoa(a.n)
	a.Data[ref] = append([]byte(nil), data...)
	return ref, "sha256:test", nil
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

func (m *MemLedger) ReserveModelAttempt(ctx context.Context, sc Scope, r Reservation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.Validate(); err != nil {
		return err
	}
	if m.recent && (r.DailyLimit > 0 || r.RunLimit > 0) {
		return errors.ErrUnsupported
	}
	req := m.Requests[r.Attempt.ModelRequestID]
	if req == nil || req.scope != sc {
		return errors.New("model request missing")
	}
	day, run := Balance{Limit: r.DailyLimit}, Balance{Limit: r.RunLimit}
	for _, prev := range m.Requests {
		if prev.scope.TenantID != sc.TenantID {
			continue
		}
		for id, h := range prev.holds {
			old := prev.reservations[id]
			if old.LogicalKey == r.LogicalKey && (h.State != Released || old.Attempt.ID == r.Attempt.ID) {
				if old.Attempt.ID == r.Attempt.ID && old.RequestDigest == r.RequestDigest {
					return nil
				}
				return errf(ErrDuplicateAttempt, true, "model attempt already recorded")
			}
			for _, b := range []*Balance{&day, &run} {
				if b == &run && sc.RunID != prev.scope.RunID {
					continue
				}
				if h.State == Settled {
					if b == &day && prev.day != req.day {
						continue
					}
					b.Spent += h.Actual
					b.Frozen = b.Frozen || b.Limit > 0 && h.Actual > h.Upper
				} else if h.State != Released {
					b.Held += h.Upper
				}
			}
		}
	}
	for _, b := range []*Balance{&day, &run} {
		if err := b.Reserve(b.Limit, r.Estimate.CostMicros, 0); err != nil {
			return err
		}
	}
	req.reservations[r.Attempt.ID] = r
	req.holds[r.Attempt.ID] = BudgetHold{State: Held, Upper: r.Estimate.CostMicros, Revision: 1}
	m.Attempts = appendRecord(m.Attempts, r.Attempt, m.recent)
	m.Usage = appendRecord(m.Usage, r.Estimate, m.recent)
	return nil
}

func (m *MemLedger) ClaimModelSend(ctx context.Context, sc Scope, a AttemptRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	req := m.Requests[a.ModelRequestID]
	if req == nil || req.scope != sc || req.holds[a.ID].State != Held || m.FenceOK != nil && !m.FenceOK(sc) {
		return errf(ErrFenceLost, false, "send claim unavailable")
	}
	h := req.holds[a.ID]
	h.State = Sending
	req.holds[a.ID] = h
	return nil
}

func (m *MemLedger) RecordModelOutcome(ctx context.Context, sc Scope, o ModelOutcome) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	req := m.Requests[o.Result.ModelRequestID]
	if req == nil || req.scope != sc {
		return errors.New("model request missing")
	}
	h := req.holds[o.Result.ID]
	next, err := h.Next(o)
	if err != nil || next == h {
		return err
	}
	req.holds[o.Result.ID] = next
	m.Usage = appendRecord(m.Usage, o.Usage, m.recent)
	m.Results = appendRecord(m.Results, o.Result, m.recent)
	return nil
}
