CREATE TABLE work_revocations (
  tenant_id TEXT NOT NULL,
  work_id UUID NOT NULL,
  generation INT NOT NULL,
  source_work_id UUID NOT NULL,
  source_generation INT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  next_attempt_at TIMESTAMPTZ NOT NULL,
  completed_at TIMESTAMPTZ,
  PRIMARY KEY (tenant_id, work_id, generation)
);

CREATE INDEX idx_work_revocations_pending ON work_revocations (next_attempt_at, created_at)
  WHERE completed_at IS NULL;
CREATE INDEX idx_work_revocations_source ON work_revocations (tenant_id, source_work_id, source_generation)
  WHERE completed_at IS NULL;

ALTER TABLE admission_reservations ADD COLUMN work_generation INT NOT NULL DEFAULT 0;

UPDATE admission_reservations
SET work_generation = substring(idempotency_key FROM '^stage:[^:]+:g([0-9]{1,9}):')::INT
WHERE resource = 'model_run' AND idempotency_key ~ ('^stage:' || work_id || ':g[0-9]{1,9}:');

-- Resume cancellation for trees closed before durable revocations existed.
WITH RECURSIVE targets(tenant_id, work_id, generation, source_work_id, source_generation) AS (
  SELECT tenant_id, id, generation, id, generation FROM agent_works WHERE status = 'CANCELLED'
  UNION
  SELECT w.tenant_id, w.id, w.generation, t.source_work_id, t.source_generation
  FROM targets t JOIN agent_works w ON w.tenant_id = t.tenant_id AND w.parent_work_id = t.work_id
)
INSERT INTO work_revocations (tenant_id, work_id, generation, source_work_id, source_generation, created_at, next_attempt_at)
SELECT tenant_id, work_id, generation, source_work_id, source_generation, now(), now() FROM targets
ON CONFLICT DO NOTHING;

WITH RECURSIVE history(tenant_id, work_id, source_work_id, source_generation, cutoff) AS (
  SELECT e.tenant_id, e.work_id, e.work_id,
         CASE WHEN e.payload->>'generation' ~ '^[0-9]{1,9}$' THEN (e.payload->>'generation')::INT ELSE 0 END,
         e.occurred_at
  FROM work_events e JOIN agent_works w ON w.tenant_id=e.tenant_id AND w.id=e.work_id
  WHERE e.type='work.status_changed' AND e.payload->>'to'='CANCELLED' AND w.status<>'CANCELLED'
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
SELECT tenant_id, work_id, generation, source_work_id, source_generation, cutoff, now()
FROM generations WHERE generation>0 ON CONFLICT DO NOTHING;

ALTER TABLE work_revocations ENABLE ROW LEVEL SECURITY;
ALTER TABLE work_revocations FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON work_revocations USING (harness_tenant_visible(tenant_id))
  WITH CHECK (harness_tenant_visible(tenant_id));
