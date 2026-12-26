package cpsql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/experience"
	"go-sre-harness/internal/work"
)

const reviewEvent = "incident.reviewed"

func (s *Store) IncidentReview(ctx context.Context, tenant, id string) (*experience.Assessment, error) {
	return s.currentAssessment(ctx, s.reader(), tenant, id)
}

func (s *Store) currentAssessment(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, tenant, id string) (*experience.Assessment, error) {
	var a experience.Assessment
	var data jb
	err := q.QueryRowContext(ctx, s.q("SELECT payload,event_seq,actor_id FROM work_events WHERE tenant_id=? AND work_id=? AND type=? ORDER BY event_seq DESC LIMIT 1"), tenant, id, reviewEvent).Scan(&data, &a.Seq, &a.Reviewer)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(data, &a); err != nil {
		return nil, err
	}
	return &a, nil
}

func (s *Store) ReviewIncident(ctx context.Context, w work.Work, actor string, req experience.Assessment) (int64, error) {
	var seq int64
	err := s.tx(ctx, func(tx *sql.Tx) error {
		live, err := s.lockWork(ctx, tx, w.TenantID, w.ID)
		if err != nil {
			return err
		}
		if actor == "" || (live.Kind != work.KindIncident && live.Kind != work.KindAIInfra) || live.ParentID != "" || !live.Status.Terminal() || live.Status == work.StatusCancelled || !cpkit.ValidID(req.Evidence) || req.Fingerprint == "" {
			return fmt.Errorf("%w: invalid incident review", work.ErrInvalid)
		}
		current, err := s.currentAssessment(ctx, tx, w.TenantID, w.ID)
		if err != nil {
			return err
		}
		var previous int64
		if current != nil {
			previous = current.Seq
			if current.Reviewer == actor && cpkit.MustHash(current) == cpkit.MustHash(req) {
				seq = previous
				return nil
			}
		}
		if previous != req.ExpectedSeq || w.Version != live.Version || w.LastSeq != live.LastSeq {
			return work.ErrVersionConflict
		}
		var exists int
		if err = tx.QueryRowContext(ctx, s.q("SELECT COUNT(*) FROM work_evidence WHERE tenant_id=? AND work_id=? AND id=?"), w.TenantID, w.ID, req.Evidence).Scan(&exists); err != nil {
			return err
		}
		if exists != 1 {
			return ErrEvidenceNotFound
		}
		snapshot := *s
		snapshot.snapshot = tx
		detail, err := (experience.Source{Ledger: &snapshot}).Read(ctx, live, s.now(), false)
		if err != nil {
			return err
		}
		if detail.Fingerprint != req.Fingerprint {
			return work.ErrVersionConflict
		}
		if err := detail.ValidateReview(req.Review); err != nil {
			return err
		}
		if err = s.appendEvents(ctx, tx, &live, "user", actor, s.now(), []work.NewEvent{{Type: reviewEvent, Payload: req}}); err != nil {
			return err
		}
		seq = live.LastSeq
		return s.saveWorkCounters(ctx, tx, live)
	})
	return seq, err
}
