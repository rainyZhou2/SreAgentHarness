package localstore

import (
	"context"
	"sort"
	"time"

	"go-sre-harness/internal/domain"
	gw "go-sre-harness/internal/gateway"
	contracts "go-sre-harness/internal/store"
)

type modelAttemptRec struct {
	ID           string     `json:"id"`
	AttemptNo    int        `json:"attempt_no"`
	EndpointID   string     `json:"endpoint_id"`
	Model        string     `json:"model"`
	Status       string     `json:"status"`
	FinishReason string     `json:"finish_reason,omitempty"`
	ErrorCode    string     `json:"error_code,omitempty"`
	ResponseRef  string     `json:"response_ref,omitempty"`
	TTFTms       int64      `json:"ttft_ms,omitempty"`
	InputTokens  int64      `json:"input_tokens,omitempty"`
	OutputTokens int64      `json:"output_tokens,omitempty"`
	CachedTokens int64      `json:"cached_input_tokens,omitempty"`
	CostMicros   int64      `json:"cost_micros,omitempty"`
	StartedAt    time.Time  `json:"started_at"`
	EndedAt      *time.Time `json:"ended_at,omitempty"`
}

type modelReqRec struct {
	ID          string            `json:"id"`
	TenantID    string            `json:"tenant_id"`
	RunID       string            `json:"run_id"`
	StepID      string            `json:"step_id"`
	ModelAlias  string            `json:"model_alias"`
	Status      string            `json:"status"`
	ErrorCode   string            `json:"error_code,omitempty"`
	ManifestRef string            `json:"manifest_ref,omitempty"`
	RequestHash string            `json:"request_hash,omitempty"`
	ResponseRef string            `json:"response_ref,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	FinishedAt  *time.Time        `json:"finished_at,omitempty"`
	Attempts    []modelAttemptRec `json:"attempts,omitempty"`
}

func (s *Store) saveModelReq(v modelReqRec) {
	s.put("modelreq", v.ID, v.RunID, 0, v)
}

func (s *Store) CreateModelRequest(ctx context.Context, sc gw.Scope, rec gw.RequestRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		s.saveModelReq(modelReqRec{ID: rec.ID, TenantID: sc.TenantID, RunID: sc.RunID, StepID: sc.StepID,
			ModelAlias: rec.ModelAlias, Status: "QUEUED", ManifestRef: rec.ManifestRef,
			RequestHash: rec.RequestHash, CreatedAt: now()})
		return nil
	})
}

func (s *Store) StartModelAttempt(ctx context.Context, sc gw.Scope, rec gw.AttemptRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		r, ok, err := readObject[modelReqRec](ctx, s.db, "modelreq", rec.ModelRequestID)
		if err != nil {
			return err
		}
		if !ok || r.TenantID != sc.TenantID || r.RunID != sc.RunID {
			return domain.ErrNotFound
		}
		for _, attempt := range r.Attempts {
			if attempt.ID == rec.ID {
				return nil
			}
		}
		r.Attempts = append(r.Attempts, modelAttemptRec{ID: rec.ID, AttemptNo: rec.AttemptNo,
			EndpointID: rec.EndpointID, Model: rec.ModelID, Status: "SENT", StartedAt: now()})
		r.Status = "INFLIGHT"
		s.put("modelattempt", rec.ID, r.ID, 0, map[string]string{"request_id": r.ID})
		s.saveModelReq(r)
		return nil
	})
}

func (s *Store) AppendUsage(ctx context.Context, tenantID string, rec gw.UsageRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		owner, ok, err := readObject[struct {
			ID string `json:"request_id"`
		}](ctx, s.db, "modelattempt", rec.AttemptID)
		if err != nil {
			return err
		}
		if !ok {
			return domain.ErrNotFound
		}
		r, ok, err := readObject[modelReqRec](ctx, s.db, "modelreq", owner.ID)
		if err != nil {
			return err
		}
		if !ok || r.TenantID != tenantID {
			return domain.ErrNotFound
		}
		for i := range r.Attempts {
			if r.Attempts[i].ID != rec.AttemptID {
				continue
			}
			if rec.Usage != nil {
				r.Attempts[i].InputTokens = rec.Usage.InputTokens
				r.Attempts[i].OutputTokens = rec.Usage.OutputTokens
				r.Attempts[i].CachedTokens = rec.Usage.CachedInputTokens
			}
			r.Attempts[i].CostMicros = rec.CostMicros
			s.saveModelReq(r)

			return nil
		}
		return domain.ErrNotFound
	})
}

func (s *Store) FinishModelAttempt(ctx context.Context, sc gw.Scope, rec gw.AttemptResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		r, ok, err := readObject[modelReqRec](ctx, s.db, "modelreq", rec.ModelRequestID)
		if err != nil {
			return err
		}
		if !ok || r.TenantID != sc.TenantID || r.RunID != sc.RunID {
			return domain.ErrNotFound
		}

		for i := range r.Attempts {
			if r.Attempts[i].ID != rec.ID {
				continue
			}
			a := &r.Attempts[i]
			a.Status, a.ResponseRef, a.FinishReason, a.ErrorCode = rec.Status, rec.ResponseRef, rec.FinishReason, rec.ErrorCode
			a.TTFTms = rec.TTFT.Milliseconds()
			a.InputTokens, a.OutputTokens, a.CachedTokens = rec.Usage.InputTokens, rec.Usage.OutputTokens, rec.Usage.CachedInputTokens
			a.CostMicros = rec.CostMicros
			end := now()
			a.EndedAt = &end
			s.saveModelReq(r)
			return nil
		}
		return domain.ErrNotFound
	})
}

func (s *Store) FinishModelRequest(ctx context.Context, sc gw.Scope, rec gw.RequestResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		r, ok, err := readObject[modelReqRec](ctx, s.db, "modelreq", rec.ID)
		if err != nil {
			return err
		}
		if !ok || r.TenantID != sc.TenantID || r.RunID != sc.RunID {
			return domain.ErrNotFound
		}
		r.Status, r.ResponseRef, r.ErrorCode = rec.Status, rec.ResponseRef, rec.ErrorCode
		end := now()
		r.FinishedAt = &end
		s.saveModelReq(r)
		return nil
	})
}

func (s *Store) SpentMicros(ctx context.Context, tenantID string, since time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	summary, err := s.costLocked(ctx, tenantID, "", since)
	return summary.CostMicros, err
}

func (s *Store) visitRequests(ctx context.Context, tenantID, runID string, since time.Time, visit func(modelReqRec)) error {
	query := `SELECT data FROM objects WHERE kind='modelreq' AND json_extract(data,'$.tenant_id')=?`
	args := []any{tenantID}
	if runID != "" {
		query += " AND parent=?"
		args = append(args, runID)
	}
	if !since.IsZero() {
		query += " AND rtrim(json_extract(data,'$.created_at'),'Z')>=?"
		args = append(args, since.UTC().Format(sqliteTimestamp))
	}
	return visitObjects(ctx, s.db, query, func(r modelReqRec) bool { visit(r); return true }, args...)
}

func (s *Store) ListModelRequests(ctx context.Context, tenantID, runID string) ([]contracts.ModelRequestView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []contracts.ModelRequestView
	err := s.visitRequests(ctx, tenantID, runID, time.Time{}, func(r modelReqRec) {
		if r.RunID != runID {
			return
		}
		v := contracts.ModelRequestView{ID: r.ID, StepID: r.StepID, ModelAlias: r.ModelAlias, Status: r.Status,
			ManifestRef: r.ManifestRef, RequestHash: r.RequestHash, CreatedAt: r.CreatedAt, FinishedAt: r.FinishedAt}
		if r.ResponseRef != "" {
			v.ResponseRef = &r.ResponseRef
		}
		if r.ErrorCode != "" {
			v.ErrorCode = &r.ErrorCode
		}
		for _, a := range r.Attempts {
			av := contracts.ModelAttemptView{ID: a.ID, AttemptNo: a.AttemptNo, EndpointID: a.EndpointID, Model: a.Model,
				Status: a.Status}
			if a.FinishReason != "" {
				av.FinishReason = &a.FinishReason
			}
			v.Attempts = append(v.Attempts, av)
		}
		out = append(out, v)
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out, nil
}

func (s *Store) costLocked(ctx context.Context, tenantID, runID string, since time.Time) (contracts.CostSummary, error) {
	out := contracts.CostSummary{ByModel: map[string]int64{}}
	err := s.visitRequests(ctx, tenantID, runID, since, func(r modelReqRec) {
		out.Requests++
		for _, a := range r.Attempts {
			out.Attempts++
			out.InputTokens += a.InputTokens
			out.OutputTokens += a.OutputTokens
			out.CachedInputTokens += a.CachedTokens
			out.CostMicros += a.CostMicros
			out.ByModel[a.Model] += a.CostMicros
		}
	})
	if err != nil {
		return contracts.CostSummary{}, err
	}
	out.CostUSD = float64(out.CostMicros) / 1e6
	return out, nil
}

func (s *Store) RunCost(ctx context.Context, tenantID, runID string) (contracts.CostSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.costLocked(ctx, tenantID, runID, time.Time{})
}

func (s *Store) TenantCost(ctx context.Context, tenantID string, since time.Time) (contracts.CostSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.costLocked(ctx, tenantID, "", since)
}

var _ gw.Ledger = (*Store)(nil)

// RunUsage is the run's model spend for the kernel's run budget.
func (s *Store) RunUsage(ctx context.Context, tenantID, runID string) (domain.RunUsage, error) {
	c, err := s.RunCost(ctx, tenantID, runID)
	if err != nil {
		return domain.RunUsage{}, err
	}
	return domain.RunUsage{Requests: c.Requests, InputTokens: c.InputTokens, OutputTokens: c.OutputTokens,
		CostMicros: c.CostMicros}, nil
}
