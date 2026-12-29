package cpsql

import (
	"context"
	"fmt"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
)

// The result covers one stable-ID page in a single statement snapshot.
type InboxAudit struct {
	Scanned, Pending, Completed, Dead         int
	MissingDecision, MissingWake, MissingWork int
	Next                                      string
}

func (s *Store) AuditInbox(ctx context.Context, after string, limit int) (InboxAudit, error) {
	var out InboxAudit
	if limit < 1 || limit > 1000 || after != "" && !cpkit.ValidID(after) {
		return out, eventing.ErrInvalid
	}
	where := ""
	var args []any
	if after != "" {
		where = "WHERE id>?"
		args = append(args, after)
	}
	wakeRows := `json_each(d.detail,'$.wakes') r LEFT JOIN work_outbox_messages o
 ON o.tenant_id=i.tenant_id AND o.id=json_extract(r.value,'$.id') AND o.work_id=json_extract(r.value,'$.work_id')`
	if s.d == Postgres {
		wakeRows = `jsonb_to_recordset(d.detail->'wakes') AS r(id uuid,work_id uuid) LEFT JOIN work_outbox_messages o
 ON o.tenant_id=i.tenant_id AND o.id=r.id AND o.work_id=r.work_id`
	}
	rows, err := s.db.QueryContext(ctx, s.q(`WITH page AS (SELECT id,tenant_id,processing_state,decision,work_id
 FROM event_inbox `+where+` ORDER BY id LIMIT ?)
 SELECT i.id,i.processing_state,
 (d.inbox_id IS NULL OR COALESCE(i.decision,'')<>d.decision OR i.work_id IS DISTINCT FROM d.work_id),
 (i.work_id IS NOT NULL AND w.id IS NULL),
 EXISTS(SELECT 1 FROM `+wakeRows+` WHERE o.id IS NULL)
 FROM page i LEFT JOIN event_correlation_decisions d ON d.tenant_id=i.tenant_id AND d.inbox_id=i.id
 LEFT JOIN agent_works w ON w.tenant_id=i.tenant_id AND w.id=i.work_id ORDER BY i.id`), append(args, limit)...)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var state string
		var noDecision, noWork, noWake bool
		if err := rows.Scan(&out.Next, &state, &noDecision, &noWork, &noWake); err != nil {
			return out, err
		}
		out.Scanned++
		switch state {
		case eventing.StateNew, eventing.StateFailed:
			out.Pending++
		case eventing.StateDead:
			out.Dead++
		case eventing.StateProcessed, eventing.StateIgnored:
			out.Completed++
			if noDecision {
				out.MissingDecision++
			}
			if noWork {
				out.MissingWork++
			}
			if noWake {
				out.MissingWake++
			}
		default:
			return out, fmt.Errorf("unsupported inbox state: %w", eventing.ErrInvalid)
		}
	}
	if out.Scanned < limit {
		out.Next = ""
	}
	return out, rows.Err()
}
