package cpsql

import (
	"context"
	"database/sql"
	"maps"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/work"
)

func (s *Store) workCandidates(q work.Queue, now time.Time, limit int) (string, []any) {
	due, dueArgs := s.workDue(now)
	where := `wake_at IS NOT NULL AND ` + due + `
        AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED')
        AND NOT EXISTS (SELECT 1 FROM work_revocations r WHERE r.tenant_id=w.tenant_id AND r.work_id=w.id AND r.generation>=w.generation)`
	order := queueRank + ", "
	if q != "" {
		where += " AND w.queue=?"
		dueArgs = append(dueArgs, string(q))
		order = ""
	}
	priority, args := s.effectivePriority(now)
	f := s.Fairness
	if !f.FairTenants && len(f.TenantWeights) == 0 {
		return "SELECT w.id FROM agent_works w WHERE " + where + " ORDER BY " + order + priority + " DESC, wake_at, id LIMIT ?", append(append(dueArgs, args...), limit)
	}
	args = append(args, dueArgs...)
	clock := "statement_timestamp()"
	if s.d == SQLite {
		clock = "?"
		args = append(args, s.t(now))
	}
	busy := "lease_until IS NOT NULL AND lease_until > " + clock
	if q != "" {
		busy += " AND queue=?"
		args = append(args, string(q))
	}
	weight := "1.0"
	for _, tenant := range slices.Sorted(maps.Keys(f.TenantWeights)) {
		if f.TenantWeights[tenant] <= 0 {
			continue
		}
		if weight == "1.0" {
			weight = "CASE w.tenant_id"
		}
		weight += " WHEN ? THEN CAST(? AS DOUBLE PRECISION)"
		args = append(args, tenant, float64(f.TenantWeights[tenant]))
	}
	if weight != "1.0" {
		weight += " ELSE 1.0 END"
	}
	// Include earlier picks across priority classes in projected tenant load.
	query := `WITH eligible AS (
        SELECT w.id, w.tenant_id, w.queue, w.wake_at, w.version, w.lease_epoch, ` + priority + ` AS score
        FROM agent_works w WHERE ` + where + `
    ), ranked AS (
        SELECT e.*,row_number() OVER (PARTITION BY queue,tenant_id ORDER BY score DESC,wake_at,id) AS turn FROM eligible e
    ), active AS (
        SELECT tenant_id,queue,count(*) AS held FROM agent_works WHERE ` + busy + ` GROUP BY tenant_id,queue
    ) SELECT w.id FROM ranked r JOIN agent_works w ON w.id=r.id AND w.version=r.version AND w.lease_epoch=r.lease_epoch
        AND w.wake_at=r.wake_at
        LEFT JOIN active a ON a.tenant_id=r.tenant_id AND a.queue=r.queue
        ORDER BY `
	if q == "" {
		query += strings.Replace(queueRank, "CASE queue", "CASE w.queue", 1) + ", "
	}
	query += "r.score DESC,(coalesce(a.held,0)+r.turn-1)/" + weight + ",w.wake_at,w.id LIMIT ?"
	return query, append(args, limit)
}

func (s *Store) effectivePriority(now time.Time) (string, []any) {
	f := s.Fairness
	if f.Aging <= 0 || f.MaxBoost <= 0 {
		return "priority", nil
	}
	if s.d == Postgres {
		return "priority::bigint+least(floor(extract(epoch FROM (statement_timestamp()-wake_at)) / ?::numeric),?::numeric)", []any{f.Aging.Seconds(), f.MaxBoost}
	}
	return "priority+MIN(CAST((? - wake_at)/? AS INTEGER),?)", []any{s.t(now), f.Aging.Seconds() * 1e6, f.MaxBoost}
}

func (s *Store) claimPostgresBatch(ctx context.Context, tx *sql.Tx, candidates string, args []any, owner string, lease time.Duration) ([]work.Work, error) {
	query := `WITH picked AS MATERIALIZED (
        SELECT id,row_number() OVER () AS position FROM (` + candidates + ` FOR UPDATE OF w SKIP LOCKED) locked
    ), claimed AS (
        UPDATE agent_works w SET lease_owner=?,lease_epoch=w.lease_epoch+1,
            lease_until=clock_timestamp()+?::bigint*interval '1 microsecond'
        FROM picked p WHERE w.id=p.id RETURNING w.*,p.position
    ) SELECT ` + workCols + ` FROM claimed ORDER BY position`
	rows, err := tx.QueryContext(ctx, s.q(query), append(args, owner, lease.Microseconds())...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var works []work.Work
	for rows.Next() {
		w, err := scanWork(rows)
		if err != nil {
			return nil, err
		}
		works = append(works, w)
	}
	return works, rows.Err()
}
