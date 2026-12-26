package experience

import (
	"context"
	"errors"
	"time"

	"go-sre-harness/internal/work"
)

type Cursor struct {
	ID      string    `json:"before_id"`
	Updated time.Time `json:"before_updated"`
}

type Query struct {
	Resources     []string
	Limit         int
	Before        *Cursor
	Tenant        string
	Kind          work.Kind
	Subject       string
	From, Through time.Time
	Visible       func(Sample) bool
}

func (src Source) Report(ctx context.Context, q Query) (Report, error) {
	if q.Limit < 0 || q.Limit > 50 || q.Tenant == "" || q.Through.IsZero() || !q.From.Before(q.Through) || (q.Kind != work.KindIncident && q.Kind != work.KindAIInfra) {
		return Report{}, work.ErrInvalid
	}
	a := newAggregate()
	f := work.Filter{SubjectPatterns: q.Resources, TenantID: q.Tenant, RootOnly: true, CurrentSubjectOnly: true, Kind: q.Kind, Subject: q.Subject, Status: []work.Status{work.StatusSucceeded, work.StatusFailed}, Limit: 100}
	if q.Before != nil {
		f.BeforeID, f.BeforeUpdated = q.Before.ID, &q.Before.Updated
	}
	if q.Limit > 0 {
		f.Limit = max(q.Limit, 20)
	}
	visible := 0
	if !q.From.IsZero() {
		f.CreatedFrom = &q.From
	}
	for {
		roots, err := src.Ledger.ListWorks(ctx, f)
		if err != nil {
			return Report{}, err
		}
		for _, root := range roots {
			if err := ctx.Err(); err != nil {
				return Report{}, err
			}
			if root.TenantID != q.Tenant || root.ParentID != "" || root.Kind != q.Kind {
				return Report{}, work.ErrInvalid
			}
			if root.CreatedAt.Before(q.From) || root.CreatedAt.After(q.Through) {
				continue
			}
			detail, err := src.Read(ctx, root, q.Through, false)
			if errors.Is(err, work.ErrLimit) {
				// Oversized graphs have no verifiable resource scope.
				if len(q.Resources) == 0 {
					a.report.Incomplete++
				}
				continue
			}
			if err != nil {
				return Report{}, err
			}
			if q.Visible == nil || q.Visible(detail.Sample) {
				a.add(detail.Sample)
				visible++
				// A cursor is itself a disclosure of the Work and its last update.
				if visible == q.Limit {
					result := a.finish()
					result.Next = &Cursor{ID: root.ID, Updated: root.UpdatedAt}
					return result, nil
				}
			}
		}
		if len(roots) < f.Limit {
			return a.finish(), nil
		}
		last := roots[len(roots)-1]
		if last.ID == f.BeforeID {
			return Report{}, work.ErrVersionConflict
		}
		f.BeforeID, f.BeforeUpdated = last.ID, &last.UpdatedAt
	}
}
