package cpsql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/security"
	"go-sre-harness/internal/work"
)

type dutyMutation struct {
	input  duty.Input
	result *duty.State
}

func (s *Store) ApplyDuty(ctx context.Context, m work.Mutation, in duty.Input) (work.Work, *duty.State, error) {
	if m.ActorID == "" || m.ExpectedVersion <= 0 && in.Operation != "finish" || in.System != (m.ActorType == "system") || !in.System && m.Command == nil {
		return work.Work{}, nil, duty.ErrInvalid
	}
	change := &dutyMutation{input: in}
	w, applied, err := s.applyWork(ctx, m, true, change)
	if err != nil || !applied {
		return w, nil, err
	}
	return w, change.result, nil
}

func (s *Store) IncidentDuty(ctx context.Context, tenant, id string) (*duty.State, error) {
	var b jb
	err := s.reader().QueryRowContext(ctx, s.q("SELECT state FROM incident_duties WHERE tenant_id=? AND work_id=?"), tenant, id).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var state duty.State
	if err = json.Unmarshal(b, &state); err != nil {
		return nil, fmt.Errorf("decode incident duty: %w", err)
	}
	if state.Roles == nil || state.Generation < 1 {
		return nil, errors.New("incomplete incident duty")
	}
	return &state, nil
}

func (s *Store) putDuty(ctx context.Context, tx *sql.Tx, w work.Work, state duty.State) error {
	_, err := tx.ExecContext(ctx, s.q(`INSERT INTO incident_duties(tenant_id,work_id,generation,state,next_at)
 VALUES(?,?,?,?,?) ON CONFLICT (tenant_id,work_id) DO UPDATE SET
 generation=excluded.generation,state=excluded.state,next_at=excluded.next_at`), w.TenantID, w.ID, w.Generation, js(state), s.tp(state.Next()))
	return err
}

func (s *Store) startDuty(ctx context.Context, tx *sql.Tx, w work.Work, signal duty.Signal) error {
	p, ok := s.IncidentPolicies.Match(w.TenantID, w.Goal.SubjectRefs)
	if !ok || w.Kind != work.KindIncident || w.ParentID != "" {
		return nil
	}
	return s.putDuty(ctx, tx, w, duty.Start(w.Generation, w.CreatedAt, signal, p))
}

func (s *Store) transitionDuty(ctx context.Context, tx *sql.Tx, w work.Work, reopen bool, m work.Mutation, change *dutyMutation, now time.Time) ([]work.NewEvent, error) {
	if w.Kind != work.KindIncident || w.ParentID != "" {
		if change != nil {
			return nil, duty.ErrInvalid
		}
		return nil, nil
	}
	reader := *s
	reader.snapshot = tx
	state, err := reader.IncidentDuty(ctx, w.TenantID, w.ID)
	if err != nil {
		return nil, err
	}
	p, configured := s.IncidentPolicies.Match(w.TenantID, w.Goal.SubjectRefs)
	if change == nil {
		if w.Status.Terminal() {
			if state == nil {
				return nil, nil
			}
			state.Close()
		} else if state != nil && state.Notice.PendingReceipt() && (!configured || state.PolicyHash != cpkit.MustHash(p)) {
			// Never transfer an unresolved send to a different service.
			return nil, duty.ErrConflict
		} else if configured {
			fresh := duty.Restart(state, w.Generation, now, p, reopen)
			state = &fresh
		} else if state != nil {
			_, err = tx.ExecContext(ctx, s.q("DELETE FROM incident_duties WHERE tenant_id=? AND work_id=?"), w.TenantID, w.ID)
			return nil, err
		} else {
			return nil, nil
		}
		if err = s.putDuty(ctx, tx, w, *state); err != nil {
			return nil, err
		}
		return []work.NewEvent{{Type: "incident.duty_changed", Payload: state}}, nil
	}
	in := change.input
	if in.Generation != w.Generation || w.Status.Terminal() && (state == nil || (in.Operation != "resolve_notice" && in.Operation != "finish")) {
		return nil, duty.ErrConflict
	}
	if state == nil || state.Generation != w.Generation {
		if !configured || in.System {
			return nil, duty.ErrInvalid
		}
		fresh := duty.Start(w.Generation, now, duty.Signal{}, p)
		state = &fresh
	}
	in.Actor, in.Now = m.ActorID, now
	if !in.System || state.Notice != nil && in.Operation == "tick" {
		var related []string
		if n := state.Notice; n != nil && (in.Operation == "publish" || in.Operation == "tick") {
			related = []string{n.Author, n.Approver}
		}
		stamps, revoked, err := s.lockRevocations(ctx, tx, security.Request{TenantID: w.TenantID, WorkID: w.ID, Subject: m.ActorID}, related, now)
		if err != nil {
			return nil, err
		}
		in.Revoked = len(revoked) > 0
		for _, stamp := range stamps {
			if stamp.Version > 0 {
				in.Revoked = true
			}
		}
	}
	events, err := state.Apply(p, in)
	if err != nil {
		return nil, err
	}
	if err = s.putDuty(ctx, tx, w, *state); err != nil {
		return nil, err
	}
	change.result = state
	updates := make([]work.NewEvent, 0, len(events))
	for _, event := range events {
		updates = append(updates, work.NewEvent{Type: "incident." + event.Kind, Payload: struct {
			Event duty.Event  `json:"event"`
			State *duty.State `json:"duty"`
		}{event, state}})
	}
	return updates, nil
}

// DueDuties returns candidates only. The Work CAS fences competing schedulers.
func (s *Store) DueDuties(ctx context.Context, now time.Time, limit int) ([]work.Work, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT d.tenant_id,d.work_id,d.generation,w.version FROM incident_duties d
 JOIN agent_works w ON w.tenant_id=d.tenant_id AND w.id=d.work_id AND w.generation=d.generation
 WHERE d.next_at<=? AND w.status NOT IN ('SUCCEEDED','FAILED','CANCELLED')
 ORDER BY d.next_at,d.tenant_id,d.work_id LIMIT ?`), s.t(now), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []work.Work
	for rows.Next() {
		var w work.Work
		if err := rows.Scan(&w.TenantID, &w.ID, &w.Generation, &w.Version); err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// WithIncidentPolicies binds the service policies at composition time. The
// caller retains ownership of the shared database connection pool.
func (s *Store) WithIncidentPolicies(policies duty.Policies) *Store {
	bound := *s
	bound.ownsDB = false
	bound.IncidentPolicies = policies
	return &bound
}
