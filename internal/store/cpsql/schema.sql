-- migration 0020_work_core
-- v2 control plane: the Work aggregate (RFC §5, §17). A Work is a long-lived
-- goal spanning many runs. State changes are version-CAS mutations that append
-- a gap-free timeline event in the same transaction.
CREATE TABLE agent_works (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('NEW','PLANNING','ACTIVE','WAITING','VERIFYING','BLOCKED',
    'SUSPENDED','SUCCEEDED','FAILED','CANCELLED')),
  title TEXT NOT NULL,
  goal TEXT NOT NULL,
  goal_hash TEXT NOT NULL,
  template TEXT NOT NULL,
  template_id TEXT NOT NULL,
  template_version INTEGER NOT NULL,
  generation INTEGER NOT NULL DEFAULT 1 CHECK (generation >= 1),
  stage INTEGER NOT NULL DEFAULT 0 CHECK (stage >= 0),
  stage_state TEXT,
  replans INTEGER NOT NULL DEFAULT 0,
  runs_started INTEGER NOT NULL DEFAULT 0,
  cost_micros INTEGER NOT NULL DEFAULT 0,
  reason TEXT,
  priority INTEGER NOT NULL DEFAULT 0,
  owner_actor TEXT,
  source_event TEXT,
  version INTEGER NOT NULL DEFAULT 1,
  last_event_seq INTEGER NOT NULL DEFAULT 0,
  wake_at INTEGER,
  lease_owner TEXT,
  lease_until INTEGER,
  create_idempotency_key TEXT NOT NULL,
  create_request_hash TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  closed_at INTEGER,
  UNIQUE (tenant_id, id),
  UNIQUE (tenant_id, create_idempotency_key)
);
CREATE INDEX idx_agent_works_queue ON agent_works (tenant_id, status, priority DESC, created_at);
CREATE INDEX idx_agent_works_recent ON agent_works (tenant_id, updated_at DESC, id DESC);
CREATE INDEX idx_agent_works_wake ON agent_works (wake_at) WHERE wake_at IS NOT NULL;

CREATE TABLE work_events (
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  event_seq INTEGER NOT NULL,
  event_id TEXT NOT NULL,
  type TEXT NOT NULL,
  actor_type TEXT NOT NULL,
  actor_id TEXT,
  causation_id TEXT,
  payload TEXT,
  occurred_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, work_id, event_seq),
  UNIQUE (tenant_id, event_id),
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);

-- A run may be referenced by several Works as evidence but has at most one
-- owner Work. Runs are created through the kernel (StartRun); the link is
-- tenant-scoped and the orchestrator only links runs it created.
CREATE TABLE work_run_links (
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  run_id TEXT NOT NULL,
  role TEXT NOT NULL CHECK (role IN ('owner','evidence')),
  phase TEXT NOT NULL,
  stage_id TEXT,
  agent_role TEXT,
  generation INTEGER NOT NULL,
  required INTEGER NOT NULL DEFAULT 1,
  status TEXT,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, work_id, run_id),
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE UNIQUE INDEX uq_work_run_single_owner ON work_run_links (tenant_id, run_id) WHERE role = 'owner';

CREATE TABLE work_subject_links (
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  subject_kind TEXT NOT NULL,
  subject_id TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, work_id, subject_kind, subject_id),
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE INDEX idx_work_subject_lookup ON work_subject_links (tenant_id, subject_kind, subject_id);

-- Accepted operator commands, keyed by idempotency key: a replay returns the
-- stored result instead of applying the command again.
CREATE TABLE work_commands (
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  command_type TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  actor_id TEXT,
  expected_version INTEGER,
  result TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, work_id, idempotency_key),
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);

-- Correlation groups: events of one group within the window attach to the
-- same open Work; concurrent deliveries agree through the primary key.
CREATE TABLE work_correlations (
  tenant_id TEXT NOT NULL,
  group_key TEXT NOT NULL,
  work_id TEXT NOT NULL,
  rule TEXT NOT NULL,
  hits INTEGER NOT NULL DEFAULT 1,
  first_seen INTEGER NOT NULL,
  last_seen INTEGER NOT NULL,
  expires_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, group_key),
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE INDEX idx_work_correlations_expiry ON work_correlations (expires_at);

-- migration 0021_event_inbox_watch
-- v2 control plane: unified event inbox and durable watches (RFC §6, §9).
CREATE TABLE event_inbox (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  source TEXT NOT NULL,
  external_event_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  subject_ref TEXT NOT NULL,
  correlation_id TEXT,
  dedup_key TEXT,
  envelope TEXT NOT NULL,
  payload_ref TEXT,
  payload_hash TEXT,
  occurred_at INTEGER NOT NULL,
  observed_at INTEGER NOT NULL,
  received_at INTEGER NOT NULL,
  processing_state TEXT NOT NULL DEFAULT 'NEW'
    CHECK (processing_state IN ('NEW','PROCESSED','IGNORED','FAILED','DEAD')),
  attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  work_id TEXT,
  decision TEXT,
  updated_at INTEGER NOT NULL,
  UNIQUE (tenant_id, source, external_event_id)
);
CREATE INDEX idx_event_inbox_pending ON event_inbox (received_at) WHERE processing_state IN ('NEW','FAILED');
CREATE INDEX idx_event_inbox_subject_time ON event_inbox (tenant_id, subject_ref, occurred_at DESC);
CREATE INDEX idx_event_inbox_type_time ON event_inbox (tenant_id, event_type, occurred_at DESC);
CREATE INDEX idx_event_inbox_work ON event_inbox (tenant_id, work_id) WHERE work_id IS NOT NULL;

CREATE TABLE work_watches (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  mode TEXT NOT NULL CHECK (mode IN ('event','time','either','periodic','approval')),
  predicate TEXT,
  subjects TEXT,
  purpose TEXT,
  generation INTEGER NOT NULL,
  cursor TEXT,
  status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','FIRED','EXPIRED','CANCELLED')),
  fired_by TEXT,
  checks INTEGER NOT NULL DEFAULT 0,
  interval_ms INTEGER NOT NULL DEFAULT 0,
  not_before INTEGER NOT NULL,
  next_check_at INTEGER,
  deadline INTEGER,
  version INTEGER NOT NULL DEFAULT 1,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  UNIQUE (tenant_id, id),
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE INDEX idx_watches_due ON work_watches (next_check_at) WHERE status = 'ACTIVE' AND next_check_at IS NOT NULL;
CREATE INDEX idx_watches_event ON work_watches (tenant_id, mode) WHERE status = 'ACTIVE';
CREATE INDEX idx_watches_work ON work_watches (tenant_id, work_id, status);

-- One firing per (watch, trigger): an event id, or a deterministic timer id
-- per check, so a re-scanned due watch never wakes a Work twice.
CREATE TABLE watch_firings (
  tenant_id TEXT NOT NULL,
  watch_id TEXT NOT NULL,
  firing_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  payload TEXT,
  fired_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, watch_id, firing_id),
  FOREIGN KEY (tenant_id, watch_id) REFERENCES work_watches (tenant_id, id)
);

-- migration 0022_world_state
-- v2 control plane: bitemporal world state (RFC §7). Facts and relations are
-- never updated in place except to close their valid-time interval; the
-- moment of closing is kept (closed_observed_at) so "as known at" queries
-- reproduce what the platform knew then. Different sources coexist.
CREATE TABLE world_entities (
  tenant_id TEXT NOT NULL,
  ref TEXT NOT NULL,
  kind TEXT NOT NULL,
  attributes TEXT NOT NULL DEFAULT '{}',
  source TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, ref)
);
CREATE INDEX idx_world_entities_attrs ON world_entities (tenant_id, kind);

CREATE TABLE world_facts (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  subject_ref TEXT NOT NULL,
  predicate TEXT NOT NULL,
  value TEXT NOT NULL,
  source TEXT NOT NULL,
  trust_tier TEXT NOT NULL,
  valid_from INTEGER NOT NULL,
  valid_to INTEGER,
  observed_at INTEGER NOT NULL,
  closed_observed_at INTEGER,
  confirmed_at INTEGER,
  expires_at INTEGER,
  evidence_ref TEXT,
  confidence REAL NOT NULL DEFAULT 1,
  CHECK (valid_to IS NULL OR valid_to > valid_from)
);
CREATE INDEX idx_world_facts_subject ON world_facts (tenant_id, subject_ref, predicate, valid_from DESC);
CREATE INDEX idx_world_facts_series ON world_facts (tenant_id, subject_ref, predicate, source, valid_from);

CREATE TABLE world_relations (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  from_ref TEXT NOT NULL,
  relation_type TEXT NOT NULL,
  to_ref TEXT NOT NULL,
  source TEXT NOT NULL,
  valid_from INTEGER NOT NULL,
  valid_to INTEGER,
  observed_at INTEGER NOT NULL,
  closed_observed_at INTEGER,
  CHECK (valid_to IS NULL OR valid_to > valid_from)
);
CREATE INDEX idx_world_relations_src ON world_relations (tenant_id, from_ref, relation_type, valid_from DESC);
CREATE INDEX idx_world_relations_dst ON world_relations (tenant_id, to_ref, valid_from DESC);

CREATE TABLE world_snapshots (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  as_of INTEGER NOT NULL,
  known_at INTEGER NOT NULL,
  subjects TEXT NOT NULL,
  body TEXT NOT NULL,
  digest TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  UNIQUE (tenant_id, id)
);
CREATE INDEX idx_world_snapshots_digest ON world_snapshots (tenant_id, digest);

-- migration 0023_action_outcomes
-- v2 control plane: Work-level actions and outcome evaluations (RFC §10, §11).
-- work_actions is the effect ledger of Work actions: DISPATCHED is committed
-- before the external call, and the effect key is unique, so an action can
-- never be dispatched twice under one plan. Kernel tool effects stay in
-- external_tool_effects; the two ledgers never share keys.
CREATE TABLE work_actions (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  run_id TEXT,
  stage_id TEXT,
  generation INTEGER NOT NULL,
  action_name TEXT NOT NULL,
  action_version TEXT NOT NULL,
  target_ref TEXT NOT NULL,
  plan_hash TEXT NOT NULL,
  intent_hash TEXT NOT NULL,
  effect_key TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('PROPOSED','REJECTED','WAITING_APPROVAL','READY','DISPATCHED','APPLIED',
    'FAILED','EFFECT_UNKNOWN','MANUAL_RECOVERY','VERIFYING','VERIFIED','DEGRADED','COMPENSATION_PENDING','COMPENSATED')),
  record TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1,
  dispatched_at INTEGER,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  UNIQUE (tenant_id, id),
  UNIQUE (tenant_id, work_id, plan_hash),
  UNIQUE (tenant_id, effect_key),
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE INDEX idx_work_actions_work ON work_actions (tenant_id, work_id, created_at);
CREATE INDEX idx_work_actions_state ON work_actions (tenant_id, state, updated_at);
CREATE INDEX idx_work_actions_dispatched ON work_actions (dispatched_at) WHERE state = 'DISPATCHED';

-- One in-flight action per resource (RFC §10.4 item 7).
CREATE TABLE action_target_locks (
  tenant_id TEXT NOT NULL,
  target_ref TEXT NOT NULL,
  action_id TEXT NOT NULL,
  expires_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, target_ref)
);

CREATE TABLE work_outcomes (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  spec_hash TEXT NOT NULL,
  verdict TEXT NOT NULL CHECK (verdict IN ('SATISFIED','NOT_SATISFIED','INCONCLUSIVE','UNKNOWN')),
  raw_verdict TEXT NOT NULL,
  stage_id TEXT,
  generation INTEGER NOT NULL,
  evaluation TEXT NOT NULL,
  evaluated_at INTEGER NOT NULL,
  UNIQUE (tenant_id, id),
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE INDEX idx_work_outcomes_recent ON work_outcomes (tenant_id, work_id, evaluated_at DESC);

-- migration 0024_work_evidence
-- v2 control plane: shared evidence and hypotheses across runs and agents
-- (RFC §12–13). Evidence is append-only; corrections supersede.
CREATE TABLE work_evidence (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  source_type TEXT NOT NULL,
  source_ref TEXT NOT NULL,
  content_hash TEXT NOT NULL,
  supersedes TEXT,
  record TEXT NOT NULL,
  captured_at INTEGER NOT NULL,
  UNIQUE (tenant_id, id),
  UNIQUE (tenant_id, work_id, content_hash),
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE INDEX idx_work_evidence_work ON work_evidence (tenant_id, work_id, captured_at);

CREATE TABLE work_hypotheses (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  hyp_key TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('OPEN','SUPPORTED','REFUTED','CHALLENGED','INCONCLUSIVE')),
  record TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1,
  updated_at INTEGER NOT NULL,
  UNIQUE (tenant_id, work_id, hyp_key),
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);

-- migration 0025_work_goals_assignments
-- tenant check is PostgreSQL-only: local runs live in another database and
-- the desktop runtime has one tenant.
CREATE TABLE work_goals (
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  generation INTEGER NOT NULL,
  goal TEXT NOT NULL,
  goal_hash TEXT NOT NULL,
  reason TEXT,
  actor_id TEXT,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, work_id, generation),
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
INSERT OR IGNORE INTO work_goals (tenant_id, work_id, generation, goal, goal_hash, created_at)
  SELECT tenant_id, id, generation, goal, goal_hash, created_at FROM agent_works;

ALTER TABLE work_run_links ADD COLUMN cost_micros INTEGER NOT NULL DEFAULT 0;
ALTER TABLE work_run_links ADD COLUMN outcome TEXT;
ALTER TABLE work_run_links ADD COLUMN finished_at INTEGER;
ALTER TABLE work_run_links ADD COLUMN evidence_refs TEXT;

CREATE VIEW work_assignments AS
  SELECT tenant_id, work_id, run_id, generation, stage_id, COALESCE(agent_role, phase) AS role, required,
         status, outcome, cost_micros, evidence_refs, created_at, finished_at
  FROM work_run_links WHERE role = 'owner' AND stage_id IS NOT NULL;

ALTER TABLE event_inbox ADD COLUMN payload_purged_at INTEGER;
CREATE INDEX idx_event_inbox_retention ON event_inbox (received_at)
  WHERE processing_state IN ('PROCESSED','IGNORED','DEAD');

-- migration 0027_work_queues
ALTER TABLE agent_works ADD COLUMN queue TEXT NOT NULL DEFAULT 'routine-work'
  CHECK (queue IN ('critical-mitigation','incident-investigate','routine-work','batch-evaluation','background-improvement'));
UPDATE agent_works SET queue = 'incident-investigate' WHERE kind IN ('incident','ai_infra') AND queue = 'routine-work';
UPDATE agent_works SET queue = 'background-improvement'
  WHERE template_id IN ('postmortem','follow-up') AND queue = 'routine-work';
CREATE INDEX idx_agent_works_queue_wake ON agent_works (queue, wake_at) WHERE wake_at IS NOT NULL;
CREATE INDEX idx_work_run_links_active ON work_run_links (tenant_id, work_id) WHERE role = 'owner';

-- migration 0028_observability_sources
-- v3: observability Source Catalog and query audit (design §5, §16.1).
-- A source is an operator-owned record: the endpoint and the credential are
-- references resolved on the server (endpoint_ref, credentials_ref), never a
-- URL or a secret, and never taken from tool arguments. Every change of a
-- source appends a revision, so a rollout can be audited and rolled back.
CREATE TABLE observability_sources (
  id TEXT NOT NULL,
  tenant_id TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('metrics','logs','traces','events','changes')),
  backend TEXT NOT NULL,
  endpoint_ref TEXT NOT NULL,
  credentials_ref TEXT NOT NULL DEFAULT '',
  environment TEXT NOT NULL,
  spec TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'DISABLED' CHECK (status IN ('ACTIVE','DEGRADED','DISABLED')),
  version INTEGER NOT NULL DEFAULT 1,
  health TEXT,
  created_at INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, id)
);

CREATE TABLE observability_source_revisions (
  tenant_id TEXT NOT NULL,
  source_id TEXT NOT NULL,
  version INTEGER NOT NULL,
  spec TEXT NOT NULL,
  status TEXT NOT NULL,
  actor_id TEXT NOT NULL,
  reason TEXT,
  created_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, source_id, version),
  FOREIGN KEY (tenant_id, source_id) REFERENCES observability_sources (tenant_id, id)
);

-- The audit keeps the query digest and the subject, never the expression,
-- a credential or the result body (the body is an artifact).
CREATE TABLE observability_queries (
  tenant_id TEXT NOT NULL,
  id TEXT NOT NULL,
  source_id TEXT NOT NULL,
  work_id TEXT,
  query_digest TEXT NOT NULL,
  subject_ref TEXT,
  time_start INTEGER NOT NULL,
  time_end INTEGER NOT NULL,
  result_status TEXT NOT NULL,
  result_ref TEXT,
  result_digest TEXT,
  result_count INTEGER NOT NULL DEFAULT 0,
  duration_ms INTEGER NOT NULL,
  created_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, id),
  FOREIGN KEY (tenant_id, source_id) REFERENCES observability_sources (tenant_id, id)
);
CREATE INDEX idx_observability_queries_work ON observability_queries (tenant_id, work_id, created_at DESC);
CREATE INDEX idx_observability_queries_source ON observability_queries (tenant_id, source_id, created_at DESC);

-- migration 0029_quota_reservations
-- v3: cluster-wide admission budgets (design §6.2, §16.2). A reservation is
-- taken in the same transaction that locks its budget row, so replicas can
-- never admit more than the capacity together. Release and renewal are a
-- fenced CAS on (reservation, fence_token): a late release cannot free the
-- units of a newer owner. Expired reservations are reaped, and reconciled
-- against the run links before their units are returned.
CREATE TABLE admission_budgets (
  tenant_id TEXT NOT NULL,
  queue TEXT NOT NULL,
  resource TEXT NOT NULL,
  capacity INTEGER NOT NULL CHECK (capacity >= 0),
  reserved INTEGER NOT NULL DEFAULT 0 CHECK (reserved >= 0),
  version INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, queue, resource)
);

CREATE TABLE admission_reservations (
  tenant_id TEXT NOT NULL,
  reservation_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  queue TEXT NOT NULL,
  resource TEXT NOT NULL,
  units INTEGER NOT NULL CHECK (units > 0),
  fence_token INTEGER NOT NULL,
  owner TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('ACTIVE','RELEASED','EXPIRED')),
  expires_at INTEGER NOT NULL,
  created_at INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, reservation_id),
  UNIQUE (tenant_id, idempotency_key),
  FOREIGN KEY (tenant_id, queue, resource) REFERENCES admission_budgets (tenant_id, queue, resource)
);
CREATE INDEX idx_reservations_reap ON admission_reservations (expires_at) WHERE status = 'ACTIVE';
CREATE INDEX idx_reservations_work ON admission_reservations (tenant_id, work_id) WHERE status = 'ACTIVE';

-- migration 0030_work_graph
-- v3: Work graph and agent findings (design §8, §11, §16.3).
-- A Work has at most one parent (ownership: budget and permission ceiling)
-- and any number of dependency edges to Works of the same root. The CHECK
-- only forbids a self edge; the store verifies in the inserting transaction
-- that the graph stays acyclic, within its depth and child bounds, and
-- inside one tenant.
ALTER TABLE agent_works ADD COLUMN parent_work_id TEXT;
ALTER TABLE agent_works ADD COLUMN root_work_id TEXT;
ALTER TABLE agent_works ADD COLUMN depth INTEGER NOT NULL DEFAULT 0;
CREATE INDEX idx_agent_works_parent ON agent_works (tenant_id, parent_work_id) WHERE parent_work_id IS NOT NULL;
CREATE INDEX idx_agent_works_root ON agent_works (tenant_id, root_work_id) WHERE root_work_id IS NOT NULL;

CREATE TABLE work_dependencies (
  tenant_id TEXT NOT NULL,
  parent_work_id TEXT NOT NULL,
  child_work_id TEXT NOT NULL,
  dependency_kind TEXT NOT NULL CHECK (dependency_kind IN ('after_success','after_terminal','after_signal')),
  predicate_ref TEXT,
  required INTEGER NOT NULL DEFAULT 1,
  satisfied_at INTEGER,
  created_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, parent_work_id, child_work_id),
  CHECK (parent_work_id <> child_work_id),
  FOREIGN KEY (tenant_id, parent_work_id) REFERENCES agent_works (tenant_id, id),
  FOREIGN KEY (tenant_id, child_work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE INDEX idx_work_dependencies_child ON work_dependencies (tenant_id, child_work_id);

-- Structured findings of agent assignments. Hypotheses stay the merged
-- ledger; a finding is what one agent reported, with the evidence it cited.
CREATE TABLE work_findings (
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  finding_id TEXT NOT NULL,
  run_id TEXT NOT NULL,
  role TEXT NOT NULL,
  hypothesis_key TEXT,
  verdict TEXT NOT NULL CHECK (verdict IN ('supported','refuted','insufficient','contested')),
  statement TEXT NOT NULL,
  evidence_refs TEXT NOT NULL,
  record TEXT NOT NULL,
  payload_hash TEXT NOT NULL,
  created_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, finding_id),
  UNIQUE (tenant_id, work_id, payload_hash),
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE INDEX idx_work_findings_work ON work_findings (tenant_id, work_id, created_at);

-- migration 0031_governance_quality
-- v3: world collector health, correlation decisions, change ledger and the
-- runbook registry (design §9.4, §9.5, §10.4, §12.2).
-- Collector health: a collector that stops reporting never deletes facts;
-- its facts become stale and stop satisfying action preconditions.
CREATE TABLE world_collector_health (
  tenant_id TEXT NOT NULL,
  collector TEXT NOT NULL,
  last_success_at INTEGER,
  last_attempt_at INTEGER,
  last_full_sync INTEGER,
  last_error TEXT,
  error_count INTEGER NOT NULL DEFAULT 0,
  max_age_ms INTEGER NOT NULL DEFAULT 0,
  watch_cursor TEXT,
  source_version TEXT,
  updated_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, collector)
);

-- Why an event was routed where it went: the rule and its version, the
-- candidates considered and the facts the decision relied on.
CREATE TABLE event_correlation_decisions (
  tenant_id TEXT NOT NULL,
  inbox_id TEXT NOT NULL,
  rule_name TEXT,
  rule_version TEXT,
  decision TEXT NOT NULL,
  work_id TEXT,
  detail TEXT NOT NULL,
  created_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, inbox_id)
);
CREATE INDEX idx_event_decisions_work ON event_correlation_decisions (tenant_id, work_id, created_at DESC);

-- Change ledger: releases, config, topology and manual operations with the
-- subjects they touched. A change near a symptom is a hypothesis, not a cause.
CREATE TABLE change_records (
  tenant_id TEXT NOT NULL,
  change_id TEXT NOT NULL,
  category TEXT NOT NULL CHECK (category IN ('release','config','topology','manual')),
  source TEXT NOT NULL,
  actor TEXT,
  started_at INTEGER NOT NULL,
  ended_at INTEGER,
  record TEXT NOT NULL,
  created_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, change_id)
);
CREATE INDEX idx_change_records_time ON change_records (tenant_id, started_at DESC);
CREATE TABLE change_subjects (
  tenant_id TEXT NOT NULL,
  change_id TEXT NOT NULL,
  subject_ref TEXT NOT NULL,
  started_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, change_id, subject_ref),
  FOREIGN KEY (tenant_id, change_id) REFERENCES change_records (tenant_id, change_id) ON DELETE CASCADE
);
CREATE INDEX idx_change_subjects_ref ON change_subjects (tenant_id, subject_ref, started_at DESC);

-- Runbook registry: metadata over a Work template (owner, validity,
-- rehearsal) and its track record.
CREATE TABLE runbooks (
  tenant_id TEXT NOT NULL,
  id TEXT NOT NULL,
  version INTEGER NOT NULL,
  spec TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'DRAFT' CHECK (status IN ('DRAFT','ACTIVE','EXPIRED','RETIRED')),
  last_rehearsed_at INTEGER,
  executions INTEGER NOT NULL DEFAULT 0,
  successes INTEGER NOT NULL DEFAULT 0,
  unknown_effects INTEGER NOT NULL DEFAULT 0,
  approvals TEXT,
  row_version INTEGER NOT NULL DEFAULT 1,
  updated_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, id, version)
);

-- migration 0032_alert_layering
CREATE TABLE alert_symptoms (
  tenant_id TEXT NOT NULL,
  id TEXT NOT NULL,
  symptom_key TEXT NOT NULL,
  subject_ref TEXT NOT NULL,
  kind TEXT NOT NULL,
  impact_scope TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('FIRING','RESOLVED')),
  window_start INTEGER NOT NULL,
  window_end INTEGER NOT NULL,
  active_episodes INTEGER NOT NULL CHECK (active_episodes >= 0),
  version INTEGER NOT NULL CHECK (version > 0),
  record TEXT NOT NULL,
  PRIMARY KEY (tenant_id, id),
  UNIQUE (tenant_id, symptom_key)
);
CREATE INDEX idx_alert_symptoms_subject ON alert_symptoms (tenant_id, subject_ref, state, window_end DESC);

CREATE TABLE alert_episodes (
  tenant_id TEXT NOT NULL,
  id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  alert_name TEXT NOT NULL,
  subject_ref TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('FIRING','RESOLVED')),
  symptom_id TEXT NOT NULL,
  opened_at INTEGER NOT NULL,
  last_event_at INTEGER NOT NULL,
  resolved_at INTEGER,
  reopen_count INTEGER NOT NULL DEFAULT 0 CHECK (reopen_count >= 0),
  flapping INTEGER NOT NULL DEFAULT 0,
  version INTEGER NOT NULL CHECK (version > 0),
  record TEXT NOT NULL,
  PRIMARY KEY (tenant_id, id),
  FOREIGN KEY (tenant_id, symptom_id) REFERENCES alert_symptoms (tenant_id, id)
);
CREATE UNIQUE INDEX idx_alert_episode_open ON alert_episodes (tenant_id, fingerprint) WHERE state='FIRING';
CREATE INDEX idx_alert_episode_resolution ON alert_episodes (tenant_id, alert_name, subject_ref, state, last_event_at DESC);
CREATE INDEX idx_alert_episode_symptom ON alert_episodes (tenant_id, symptom_id, state);

CREATE TABLE alert_instances (
  tenant_id TEXT NOT NULL,
  id TEXT NOT NULL,
  inbox_id TEXT NOT NULL,
  episode_id TEXT,
  symptom_id TEXT NOT NULL,
  fingerprint TEXT,
  alert_name TEXT NOT NULL,
  subject_ref TEXT NOT NULL,
  event_type TEXT NOT NULL CHECK (event_type IN ('alert.firing','alert.resolved')),
  occurred_at INTEGER NOT NULL,
  observed_at INTEGER NOT NULL,
  record TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, id),
  UNIQUE (tenant_id, inbox_id),
  FOREIGN KEY (tenant_id, symptom_id) REFERENCES alert_symptoms (tenant_id, id)
);
CREATE INDEX idx_alert_instances_episode ON alert_instances (tenant_id, episode_id, occurred_at DESC);
CREATE INDEX idx_alert_instances_subject ON alert_instances (tenant_id, subject_ref, occurred_at DESC);

-- migration 0033_unified_security
CREATE TABLE security_revocation_scope (
  tenant_id TEXT NOT NULL,
  scope_type TEXT NOT NULL CHECK (scope_type IN ('tenant','subject','work','run')),
  scope_id TEXT NOT NULL,
  version INTEGER NOT NULL CHECK (version >= 0),
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, scope_type, scope_id)
);
CREATE TABLE security_revocation_request (
  tenant_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  event_id TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, idempotency_key)
);
CREATE TABLE security_revocation_event (
  tenant_id TEXT NOT NULL,
  id TEXT NOT NULL,
  scope_type TEXT NOT NULL CHECK (scope_type IN ('tenant','subject','work','run')),
  scope_id TEXT NOT NULL,
  scope_version INTEGER NOT NULL CHECK (scope_version > 0),
  actor_id TEXT NOT NULL,
  reason TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, id)
);
CREATE INDEX idx_security_revocation_event_scope ON security_revocation_event (tenant_id, scope_type, scope_id, scope_version DESC);
CREATE TABLE security_decision_audit (
  tenant_id TEXT NOT NULL,
  decision_id TEXT NOT NULL,
  request_id TEXT NOT NULL,
  operation TEXT NOT NULL,
  effect TEXT NOT NULL,
  mode TEXT NOT NULL,
  request_json TEXT NOT NULL,
  decision_json TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, decision_id)
);
CREATE INDEX idx_security_decision_request ON security_decision_audit (tenant_id, request_id, created_at DESC);

-- migration 0038_event_recovery
ALTER TABLE work_events ADD COLUMN correlation_id TEXT;
ALTER TABLE work_events ADD COLUMN correlation_key TEXT;
ALTER TABLE work_events ADD COLUMN received_at INTEGER;
CREATE INDEX idx_work_events_correlation ON work_events (tenant_id, correlation_key, work_id, event_seq);

CREATE TABLE work_outbox_messages (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  subject TEXT NOT NULL,
  payload TEXT NOT NULL,
  publish_attempt INTEGER NOT NULL DEFAULT 0,
  next_retry_at INTEGER NOT NULL,
  claimed_until INTEGER,
  published_at INTEGER,
  created_at INTEGER NOT NULL,
  FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE INDEX idx_work_outbox_due ON work_outbox_messages (next_retry_at, created_at)
  WHERE published_at IS NULL;

CREATE TABLE source_reconcile_checkpoints (
  tenant_id TEXT NOT NULL,
  source TEXT NOT NULL,
  cursor TEXT NOT NULL DEFAULT '',
  owner TEXT,
  fencing_token INTEGER NOT NULL DEFAULT 0,
  lease_until INTEGER,
  next_retry_at INTEGER,
  last_error TEXT,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, source)
);

-- migration 0039_work_revocations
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

-- migration 0040_action_open_targets
CREATE INDEX idx_work_actions_open_lock_ref
    ON work_actions (tenant_id, json_extract(record, '$.lock_ref'))
    WHERE state IN ('DISPATCHED','EFFECT_UNKNOWN','MANUAL_RECOVERY','APPLIED','VERIFYING');

CREATE INDEX idx_work_actions_open_target_uid
    ON work_actions (tenant_id, json_extract(record, '$.target_uid'))
    WHERE state IN ('DISPATCHED','EFFECT_UNKNOWN','MANUAL_RECOVERY','APPLIED','VERIFYING');

-- migration 0041_action_recovery_compat
CREATE INDEX idx_work_actions_recovery ON work_actions (updated_at, tenant_id, id)
    WHERE state IN ('DISPATCHED','EFFECT_UNKNOWN','APPLIED','VERIFYING');

-- migration 0042_event_source_coverage
CREATE TABLE event_source_coverage (
  tenant_id TEXT NOT NULL,
  source TEXT NOT NULL,
  authority TEXT NOT NULL DEFAULT '',
  covered_from INTEGER,
  covered_through INTEGER,
  invalidated_through INTEGER,
  PRIMARY KEY (tenant_id, source),
  CHECK ((covered_from IS NULL) = (covered_through IS NULL)),
  CHECK (covered_from <= covered_through)
);

CREATE TRIGGER event_inbox_coverage_insert
  AFTER INSERT ON event_inbox FOR EACH ROW
BEGIN
  UPDATE event_source_coverage SET covered_from=NULL, covered_through=NULL,
    invalidated_through=CASE WHEN invalidated_through>covered_through THEN invalidated_through ELSE covered_through END
    WHERE tenant_id=NEW.tenant_id AND source=NEW.source
      AND NEW.occurred_at BETWEEN covered_from AND covered_through;
END;

CREATE TRIGGER event_inbox_coverage_delete
  AFTER DELETE ON event_inbox FOR EACH ROW
BEGIN
  INSERT INTO event_source_coverage (tenant_id, source, invalidated_through)
    VALUES (OLD.tenant_id, OLD.source, OLD.occurred_at)
    ON CONFLICT (tenant_id, source) DO UPDATE SET invalidated_through=CASE
      WHEN event_source_coverage.invalidated_through>excluded.invalidated_through THEN event_source_coverage.invalidated_through
      ELSE excluded.invalidated_through END;
END;

CREATE INDEX idx_event_inbox_source_type_time ON event_inbox (tenant_id,source,event_type,occurred_at);

-- migration 0047_gpu_placement
CREATE INDEX active_action_holds ON admission_reservations(tenant_id,owner,work_id,work_generation)
    WHERE status='ACTIVE' AND resource IN ('gpu_devices','hourly_usd_micros','failover_rps');

CREATE TABLE shared_capacity (
    device_key TEXT PRIMARY KEY,
    verified_at INTEGER NOT NULL
);

CREATE TABLE capacity_claims (
    device_key TEXT NOT NULL REFERENCES shared_capacity(device_key),
    claim_key TEXT NOT NULL,
    node_key TEXT NOT NULL,
    units INTEGER NOT NULL CHECK (units > 0),
    PRIMARY KEY (device_key, claim_key, node_key)
);

CREATE TABLE capacity_waiters (
    pool_key TEXT NOT NULL,
    claim_key TEXT NOT NULL,
    priority INTEGER NOT NULL,
    queued_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    PRIMARY KEY (pool_key, claim_key)
);
CREATE INDEX capacity_waiters_expiry ON capacity_waiters(expires_at);

-- migration 0048_incident_duty
CREATE TABLE incident_duties (
    tenant_id TEXT NOT NULL,
    work_id TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK (generation > 0),
    state TEXT NOT NULL,
    next_at INTEGER,
    PRIMARY KEY (tenant_id, work_id),
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE INDEX incident_duties_due ON incident_duties(next_at, tenant_id, work_id) WHERE next_at IS NOT NULL;

-- migration 0049_improvement_deadlines
ALTER TABLE agent_works ADD COLUMN improvement_due_at INTEGER;
UPDATE agent_works SET improvement_due_at=unixepoch(json_extract(goal, '$.deadline')) * 1000000
WHERE status NOT IN ('SUCCEEDED','FAILED','CANCELLED')
  AND CASE WHEN json_valid(goal) THEN json_extract(goal, '$.labels.improvement')='true'
    AND json_extract(goal, '$.labels.source_work')<>'' END;
CREATE INDEX agent_works_improvement_due ON agent_works(improvement_due_at,tenant_id,id)
    WHERE improvement_due_at IS NOT NULL AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED');
CREATE INDEX agent_works_source ON agent_works(tenant_id, CASE WHEN json_valid(goal) THEN json_extract(goal, '$.labels.source_work') ELSE 0 END, created_at DESC, id DESC)
    WHERE CASE WHEN json_valid(goal) THEN json_extract(goal, '$.labels.source_work') ELSE 0 END IS NOT NULL;

-- migration 0050_service_windows
CREATE TABLE service_windows (
    tenant_id TEXT NOT NULL,
    service_ref TEXT NOT NULL,
    start_at INTEGER NOT NULL,
    payload TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    recorded_by TEXT NOT NULL,
    recorded_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, service_ref, start_at)
);

-- migration 0051_action_reviews
ALTER TABLE work_actions ADD COLUMN review_until INTEGER;
CREATE INDEX idx_work_actions_review ON work_actions (tenant_id, id) WHERE state = 'WAITING_APPROVAL';
