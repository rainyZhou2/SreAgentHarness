CREATE TABLE work_revocations (
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  generation INTEGER NOT NULL,
  source_work_id TEXT NOT NULL,
  source_generation INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  next_attempt_at INTEGER NOT NULL,
  completed_at INTEGER,
  PRIMARY KEY (tenant_id, work_id, generation)
);

CREATE INDEX idx_work_revocations_pending ON work_revocations (next_attempt_at, created_at)
  WHERE completed_at IS NULL;
CREATE INDEX idx_work_revocations_source ON work_revocations (tenant_id, source_work_id, source_generation)
  WHERE completed_at IS NULL;

ALTER TABLE admission_reservations ADD COLUMN work_generation INTEGER NOT NULL DEFAULT 0;

WITH legacy_keys AS (
  SELECT tenant_id, reservation_id, substr(idempotency_key, length('stage:' || work_id || ':g') + 1) AS suffix
  FROM admission_reservations
  WHERE resource = 'model_run' AND idempotency_key GLOB ('stage:' || work_id || ':g[0-9]*:*')
), generations AS (
  SELECT tenant_id, reservation_id, substr(suffix, 1, instr(suffix, ':') - 1) AS generation FROM legacy_keys
)
UPDATE admission_reservations AS r
SET work_generation = CAST(g.generation AS INTEGER)
FROM generations AS g
WHERE r.tenant_id = g.tenant_id AND r.reservation_id = g.reservation_id
  AND length(g.generation) BETWEEN 1 AND 9 AND g.generation NOT GLOB '*[^0-9]*';

-- Resume cancellation for trees closed before durable revocations existed.
WITH RECURSIVE targets(tenant_id, work_id, generation, source_work_id, source_generation) AS (
  SELECT tenant_id, id, generation, id, generation FROM agent_works WHERE status = 'CANCELLED'
  UNION
  SELECT w.tenant_id, w.id, w.generation, t.source_work_id, t.source_generation
  FROM targets t JOIN agent_works w ON w.tenant_id = t.tenant_id AND w.parent_work_id = t.work_id
)
INSERT INTO work_revocations (tenant_id, work_id, generation, source_work_id, source_generation, created_at, next_attempt_at)
SELECT tenant_id, work_id, generation, source_work_id, source_generation, 0, 0 FROM targets WHERE TRUE
ON CONFLICT DO NOTHING;

WITH RECURSIVE history(tenant_id, work_id, source_work_id, source_generation, cutoff) AS (
  SELECT e.tenant_id, e.work_id, e.work_id, CAST(json_extract(e.payload, '$.generation') AS INTEGER), e.occurred_at
  FROM work_events e JOIN agent_works w ON w.tenant_id=e.tenant_id AND w.id=e.work_id
  WHERE e.type='work.status_changed' AND json_extract(e.payload, '$.to')='CANCELLED' AND w.status<>'CANCELLED'
  UNION
  SELECT w.tenant_id, w.id, h.source_work_id, h.source_generation, h.cutoff
  FROM history h JOIN agent_works w ON w.tenant_id=h.tenant_id AND w.parent_work_id=h.work_id
  WHERE w.created_at <= h.cutoff
), generations AS (
  SELECT h.*, CASE WHEN h.work_id=h.source_work_id THEN h.source_generation
    ELSE (SELECT max(g.generation) FROM work_goals g
          WHERE g.tenant_id=h.tenant_id AND g.work_id=h.work_id AND g.created_at<=h.cutoff)
    END AS generation
  FROM history h WHERE h.source_generation>0
)
INSERT INTO work_revocations (tenant_id, work_id, generation, source_work_id, source_generation, created_at, next_attempt_at)
SELECT tenant_id, work_id, generation, source_work_id, source_generation, cutoff, 0
FROM generations WHERE generation>0 ON CONFLICT DO NOTHING;
