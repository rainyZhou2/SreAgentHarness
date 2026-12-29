package cpsql

import (
	"context"
	"strings"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/work"
)

type EventReceipt struct {
	InboxID, EventID, Source, Type, Subject, State, WorkID, Decision string
}

func (s *Store) EventReceipts(ctx context.Context, tenant string, ids []string) ([]EventReceipt, error) {
	if tenant == "" || len(ids) < 1 || len(ids) > eventing.MaxBatch {
		return nil, eventing.ErrInvalid
	}
	args := []any{tenant}
	for _, id := range ids {
		if len(id) != 36 || !cpkit.ValidID(id) {
			return nil, eventing.ErrInvalid
		}
		args = append(args, strings.ToLower(id))
	}
	q := `SELECT id,external_event_id,source,event_type,subject_ref,processing_state,work_id,decision FROM event_inbox WHERE tenant_id IS NOT DISTINCT FROM ? AND id IN (?` + strings.Repeat(",?", len(ids)-1) + ")"
	rows, err := s.db.QueryContext(ctx, s.q(q), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byID := make(map[string]EventReceipt, len(ids))
	for rows.Next() {
		var r EventReceipt
		var wid, decision ns
		if err := rows.Scan(&r.InboxID, &r.EventID, &r.Source, &r.Type, &r.Subject, &r.State, &wid, &decision); err != nil {
			return nil, err
		}
		r.WorkID, r.Decision = wid.S(), decision.S()
		byID[r.InboxID] = r
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	ordered := make([]EventReceipt, len(ids))
	for i, id := range ids {
		r, ok := byID[strings.ToLower(id)]
		if !ok {
			return nil, work.ErrNotFound
		}
		ordered[i] = r
	}
	return ordered, nil
}
