package cpsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
)

// The result covers one stable-ID page in a single statement snapshot.
type InboxAudit struct {
	Scanned, Pending, Completed, Dead         int
	MissingDecision, MissingWake, MissingWork int
	After, Next                               string
}

func (s *Store) AuditInbox(ctx context.Context, after string, limit int) (InboxAudit, error) {
	return s.auditPage(ctx, s.reader(), after, "", limit)
}

func (s *Store) auditPage(ctx context.Context, db queryReader, after, through string, limit int) (InboxAudit, error) {
	out := InboxAudit{After: after}
	if limit < 1 || limit > 1000 || after != "" && !cpkit.ValidID(after) {
		return out, eventing.ErrInvalid
	}
	where := "WHERE true"
	var args []any
	if after != "" {
		where += " AND id>?"
		args = append(args, after)
	}
	if through != "" {
		where += " AND id<=?"
		args = append(args, through)
	}
	wakeRows := `json_each(d.detail,'$.wakes') r LEFT JOIN work_outbox_messages o
 ON o.tenant_id=i.tenant_id AND o.id=json_extract(r.value,'$.id') AND o.work_id=json_extract(r.value,'$.work_id')`
	if s.d == Postgres {
		wakeRows = `jsonb_to_recordset(d.detail->'wakes') AS r(id uuid,work_id uuid) LEFT JOIN work_outbox_messages o
 ON o.tenant_id=i.tenant_id AND o.id=r.id AND o.work_id=r.work_id`
	}
	rows, err := db.QueryContext(ctx, s.q(`WITH page AS (SELECT id,tenant_id,processing_state,decision,work_id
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
	if out.Scanned < limit || out.Next == through {
		out.Next = ""
	}
	return out, rows.Err()
}

// PostgreSQL replicas advance a single bounded sweep. Its row lock lives only
// for one page, so cancellation leaves the same range available for takeover.
func (s *Store) ScheduledInboxAudit(ctx context.Context, localAfter string, limit int, pageGap, cycleGap time.Duration) (InboxAudit, bool, error) {
	if limit < 1 || limit > 1000 || pageGap < time.Millisecond || cycleGap < pageGap || s.eventTx != nil {
		return InboxAudit{}, false, eventing.ErrInvalid
	}
	if s.d == SQLite {
		a, err := s.AuditInbox(ctx, localAfter, limit)
		return a, err == nil, err
	}
	var result InboxAudit
	var claimed bool
	err := s.tx(ctx, func(tx *sql.Tx) error {
		result, claimed = InboxAudit{}, false
		var after, through string
		err := tx.QueryRowContext(ctx, `SELECT COALESCE(after_id::text,''),COALESCE(through_id::text,'')
 FROM event_inbox_audit WHERE singleton AND due_at<=statement_timestamp() FOR UPDATE SKIP LOCKED`).Scan(&after, &through)
		if errors.Is(err, sql.ErrNoRows) {
			var exists bool
			if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT FROM event_inbox_audit WHERE singleton)").Scan(&exists); err != nil {
				return err
			}
			if !exists {
				return errors.New("inbox audit cursor unavailable")
			}
			return nil
		}
		if err != nil {
			return err
		}
		if through == "" {
			err = tx.QueryRowContext(ctx, `SELECT id FROM event_inbox ORDER BY id DESC LIMIT 1`).Scan(&through)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		if through != "" {
			result, err = s.auditPage(ctx, tx, after, through, limit)
			if err != nil {
				return err
			}
		}
		claimed = true
		delay := pageGap
		if result.Next == "" {
			through, delay = "", cycleGap
		}
		return eventUpdated(tx.ExecContext(ctx, `UPDATE event_inbox_audit SET after_id=$1,through_id=$2,
 due_at=clock_timestamp()+$3::bigint*interval '1 microsecond' WHERE singleton`, nullStr(result.Next), nullStr(through), delay.Microseconds()))
	})
	if err != nil {
		return InboxAudit{}, false, err
	}
	return result, claimed, nil
}
