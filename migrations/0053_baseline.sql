CREATE TABLE action_intents (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    step_id uuid NOT NULL,
    environment text NOT NULL,
    target text NOT NULL,
    tool_name text NOT NULL,
    tool_version text NOT NULL,
    input_hash text NOT NULL,
    action_hash text NOT NULL,
    risk_class text NOT NULL,
    policy_version text NOT NULL,
    effects jsonb NOT NULL,
    rollback_plan_ref text,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT action_intents_risk_class_check CHECK ((risk_class IN ('R0', 'R1', 'R2', 'R3'))),
    CONSTRAINT action_intents_pkey PRIMARY KEY (id),
    CONSTRAINT action_intents_tenant_id_id_key UNIQUE (tenant_id, id),
    CONSTRAINT action_intents_tenant_id_step_id_action_hash_key UNIQUE (tenant_id, step_id, action_hash)
);

CREATE TABLE action_target_locks (
    tenant_id text NOT NULL,
    target_ref text NOT NULL,
    action_id uuid NOT NULL,
    expires_at timestamptz NOT NULL,
    CONSTRAINT action_target_locks_pkey PRIMARY KEY (tenant_id, target_ref)
);

CREATE TABLE admission_budgets (
    tenant_id text NOT NULL,
    queue text NOT NULL,
    resource text NOT NULL,
    capacity bigint NOT NULL,
    reserved bigint DEFAULT 0 NOT NULL,
    version bigint DEFAULT 0 NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT admission_budgets_capacity_check CHECK ((capacity >= 0)),
    CONSTRAINT admission_budgets_reserved_check CHECK ((reserved >= 0)),
    CONSTRAINT admission_budgets_pkey PRIMARY KEY (tenant_id, queue, resource)
);

CREATE TABLE admission_reservations (
    tenant_id text NOT NULL,
    reservation_id uuid NOT NULL,
    work_id uuid NOT NULL,
    idempotency_key text NOT NULL,
    queue text NOT NULL,
    resource text NOT NULL,
    units bigint NOT NULL,
    fence_token bigint NOT NULL,
    owner text NOT NULL,
    status text NOT NULL,
    expires_at timestamptz NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    work_generation integer DEFAULT 0 NOT NULL,
    CONSTRAINT admission_reservations_status_check CHECK ((status IN ('ACTIVE', 'RELEASED', 'EXPIRED'))),
    CONSTRAINT admission_reservations_units_check CHECK ((units > 0)),
    CONSTRAINT admission_reservations_pkey PRIMARY KEY (tenant_id, reservation_id),
    CONSTRAINT admission_reservations_tenant_id_idempotency_key_key UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE agent_kv (
    tenant_id text NOT NULL,
    scope text NOT NULL,
    owner_id text NOT NULL,
    key text NOT NULL,
    value_inline bytea,
    value_ref text,
    value_hash text NOT NULL,
    schema_id text,
    schema_version integer DEFAULT 1 NOT NULL,
    version bigint NOT NULL,
    expires_at timestamptz,
    tombstone boolean DEFAULT false NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT agent_kv_check CHECK ((tombstone OR ((value_inline IS NULL) <> (value_ref IS NULL)))),
    CONSTRAINT agent_kv_scope_check CHECK ((scope IN ('run', 'incident', 'agent', 'service', 'organization'))),
    CONSTRAINT agent_kv_pkey PRIMARY KEY (tenant_id, scope, owner_id, key)
);

CREATE TABLE agent_kv_versions (
    tenant_id text NOT NULL,
    scope text NOT NULL,
    owner_id text NOT NULL,
    key text NOT NULL,
    version bigint NOT NULL,
    value_inline bytea,
    value_ref text,
    value_hash text,
    schema_id text,
    schema_version integer DEFAULT 1 NOT NULL,
    tombstone boolean DEFAULT false NOT NULL,
    event_id uuid,
    run_id uuid,
    step_id uuid,
    actor_type text,
    actor_id text,
    recorded_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT agent_kv_versions_pkey PRIMARY KEY (tenant_id, scope, owner_id, key, version)
);

CREATE TABLE agent_memories (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    scope text NOT NULL,
    scope_id text NOT NULL,
    memory_type text NOT NULL,
    status text NOT NULL,
    current_version bigint DEFAULT 1 NOT NULL,
    subject text NOT NULL,
    title text NOT NULL,
    content_text text NOT NULL,
    content_ref text NOT NULL,
    content_hash text NOT NULL,
    source_refs jsonb DEFAULT '[]'::jsonb NOT NULL,
    evidence_refs jsonb DEFAULT '[]'::jsonb NOT NULL,
    trust text DEFAULT 'T3'::text NOT NULL,
    sensitivity text DEFAULT 'internal'::text NOT NULL,
    confidence double precision,
    verified_by text,
    environment text,
    service_version text,
    policy_version text,
    superseded_by uuid,
    valid_from timestamptz,
    valid_until timestamptz,
    expires_at timestamptz,
    created_by text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    search_terms text DEFAULT ''::text NOT NULL,
    search_terms_v integer DEFAULT 0 NOT NULL,
    search_tsv tsvector GENERATED ALWAYS AS (to_tsvector('simple'::regconfig, ((((((COALESCE(title, '') || ' ') || COALESCE(content_text, '')) || ' ') || subject) || ' ') || search_terms))) STORED,
    reinforcements integer DEFAULT 0 NOT NULL,
    last_reinforced_at timestamptz,
    applicability jsonb,
    verified_success_count integer DEFAULT 0 NOT NULL,
    verified_failure_count integer DEFAULT 0 NOT NULL,
    last_verified_at timestamptz,
    decision_ref text DEFAULT ''::text NOT NULL,
    outcome_ref text DEFAULT ''::text NOT NULL,
    embedding_version text DEFAULT ''::text NOT NULL,
    approved_by text,
    approved_at timestamptz,
    approval_basis text DEFAULT ''::text NOT NULL,
    suspended_status text,
    CONSTRAINT agent_memories_confidence_check CHECK (((confidence IS NULL) OR ((confidence >= (0)::double precision) AND (confidence <= (1)::double precision)))),
    CONSTRAINT agent_memories_memory_type_check CHECK ((memory_type IN ('semantic', 'episodic', 'procedural'))),
    CONSTRAINT agent_memories_scope_check CHECK ((scope IN ('organization', 'service', 'incident', 'agent', 'user'))),
    CONSTRAINT agent_memories_sensitivity_check CHECK ((sensitivity IN ('public', 'internal', 'restricted'))),
    CONSTRAINT agent_memories_status_check CHECK ((status IN ('CANDIDATE', 'VERIFIED', 'APPROVED', 'CONTESTED', 'STALE', 'REVOKED', 'SUPERSEDED'))),
    CONSTRAINT agent_memories_pkey PRIMARY KEY (id),
    CONSTRAINT agent_memories_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE agent_memory_acl (
    tenant_id text NOT NULL,
    memory_id uuid NOT NULL,
    subject_type text NOT NULL,
    subject_id text NOT NULL,
    permission text NOT NULL,
    created_by text,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT agent_memory_acl_permission_check CHECK ((permission = 'read')),
    CONSTRAINT agent_memory_acl_subject_type_check CHECK ((subject_type IN ('user', 'role', 'service'))),
    CONSTRAINT agent_memory_acl_pkey PRIMARY KEY (tenant_id, memory_id, subject_type, subject_id, permission)
);

CREATE TABLE agent_memory_versions (
    tenant_id text NOT NULL,
    memory_id uuid NOT NULL,
    version bigint NOT NULL,
    content_ref text NOT NULL,
    content_hash text NOT NULL,
    status text NOT NULL,
    provenance jsonb NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT agent_memory_versions_pkey PRIMARY KEY (memory_id, version)
);

CREATE TABLE agent_profiles (
    tenant_id text NOT NULL,
    profile_id text NOT NULL,
    version bigint NOT NULL,
    spec jsonb NOT NULL,
    spec_hash text NOT NULL,
    status text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT agent_profiles_status_check CHECK ((status IN ('DRAFT', 'CANDIDATE', 'ACTIVE', 'QUARANTINED', 'ARCHIVED'))),
    CONSTRAINT agent_profiles_pkey PRIMARY KEY (tenant_id, profile_id, version)
);

CREATE TABLE agent_runs (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    incident_id uuid,
    profile_id text NOT NULL,
    profile_version bigint NOT NULL,
    status text NOT NULL,
    desired_state text DEFAULT 'RUNNING'::text NOT NULL,
    version bigint DEFAULT 0 NOT NULL,
    last_event_seq bigint DEFAULT 0 NOT NULL,
    next_step_seq bigint DEFAULT 1 NOT NULL,
    not_before timestamptz,
    context_snapshot_id uuid,
    lease_owner text,
    lease_until timestamptz,
    fence_token bigint DEFAULT 0 NOT NULL,
    create_idempotency_key text NOT NULL,
    goal_ref text NOT NULL,
    result_ref text,
    failure_reason text,
    initiator_type text NOT NULL,
    initiator_id text,
    created_at timestamptz DEFAULT now() NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    session_id uuid,
    branch_id uuid,
    turn_id uuid,
    forked_from_checkpoint_id uuid,
    compaction_epoch bigint DEFAULT 0 NOT NULL,
    rollout_id uuid,
    priority integer DEFAULT 0 NOT NULL,
    parent_run_id uuid,
    parent_step_id uuid,
    flow_node_id text DEFAULT ''::text NOT NULL,
    flow_depth integer DEFAULT 0 NOT NULL,
    work_owner jsonb,
    CONSTRAINT agent_runs_check CHECK (((lease_owner IS NULL) = (lease_until IS NULL))),
    CONSTRAINT agent_runs_desired_state_check CHECK ((desired_state IN ('RUNNING', 'PAUSED', 'CANCELLED'))),
    CONSTRAINT agent_runs_initiator_type_check CHECK ((initiator_type IN ('user', 'service_principal', 'system', 'unknown'))),
    CONSTRAINT agent_runs_status_check CHECK ((status IN ('PENDING_ACTIVATION', 'QUEUED', 'RUNNING', 'PAUSED', 'WAITING_APPROVAL', 'WAITING_CHILDREN', 'WAITING_INPUT', 'NEEDS_HUMAN', 'CANCELLED', 'COMPLETED', 'FAILED'))),
    CONSTRAINT ck_run_turn_session CHECK (((turn_id IS NULL) OR ((session_id IS NOT NULL) AND (branch_id IS NOT NULL)))),
    CONSTRAINT agent_runs_pkey PRIMARY KEY (id),
    CONSTRAINT agent_runs_tenant_id_create_idempotency_key_key UNIQUE (tenant_id, create_idempotency_key),
    CONSTRAINT agent_runs_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE agent_steps (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    seq bigint NOT NULL,
    kind text NOT NULL,
    executor_name text NOT NULL,
    status text NOT NULL,
    input_ref text NOT NULL,
    input_hash text NOT NULL,
    output_ref text,
    output_hash text,
    status_reason text,
    context_snapshot_id uuid,
    current_attempt integer DEFAULT 0 NOT NULL,
    next_attempt_at timestamptz,
    created_at timestamptz DEFAULT now() NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    output_revision integer DEFAULT 0 NOT NULL,
    summary jsonb,
    flow_node_id text DEFAULT ''::text NOT NULL,
    CONSTRAINT agent_steps_kind_check CHECK ((kind IN ('reason', 'tool', 'retrieve_memory', 'compact', 'flow', 'plan', 'plan_review'))),
    CONSTRAINT agent_steps_status_check CHECK ((status IN ('PENDING', 'RUNNING', 'WAITING_APPROVAL', 'WAITING_CHILDREN', 'WAITING_INPUT', 'RETRY_WAIT', 'SUCCEEDED', 'FAILED', 'SKIPPED', 'CANCELLED', 'UNKNOWN', 'RECONCILING', 'NEEDS_HUMAN'))),
    CONSTRAINT agent_steps_pkey PRIMARY KEY (id),
    CONSTRAINT agent_steps_run_id_seq_key UNIQUE (run_id, seq),
    CONSTRAINT agent_steps_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE agent_works (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    kind text NOT NULL,
    status text NOT NULL,
    title text NOT NULL,
    goal jsonb NOT NULL,
    goal_hash text NOT NULL,
    template jsonb NOT NULL,
    template_id text NOT NULL,
    template_version integer NOT NULL,
    generation integer DEFAULT 1 NOT NULL,
    stage integer DEFAULT 0 NOT NULL,
    stage_state jsonb,
    replans integer DEFAULT 0 NOT NULL,
    runs_started integer DEFAULT 0 NOT NULL,
    cost_micros bigint DEFAULT 0 NOT NULL,
    reason text,
    priority integer DEFAULT 0 NOT NULL,
    owner_actor text,
    source_event text,
    version bigint DEFAULT 1 NOT NULL,
    last_event_seq bigint DEFAULT 0 NOT NULL,
    wake_at timestamptz,
    lease_owner text,
    lease_until timestamptz,
    create_idempotency_key text NOT NULL,
    create_request_hash text NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    closed_at timestamptz,
    queue text DEFAULT 'routine-work'::text NOT NULL,
    parent_work_id uuid,
    root_work_id uuid,
    depth integer DEFAULT 0 NOT NULL,
    improvement_due_at timestamptz,
    CONSTRAINT agent_works_generation_check CHECK ((generation >= 1)),
    CONSTRAINT agent_works_queue_check CHECK ((queue IN ('critical-mitigation', 'incident-investigate', 'routine-work', 'batch-evaluation', 'background-improvement'))),
    CONSTRAINT agent_works_stage_check CHECK ((stage >= 0)),
    CONSTRAINT agent_works_status_check CHECK ((status IN ('NEW', 'PLANNING', 'ACTIVE', 'WAITING', 'VERIFYING', 'BLOCKED', 'SUSPENDED', 'SUCCEEDED', 'FAILED', 'CANCELLED'))),
    CONSTRAINT agent_works_pkey PRIMARY KEY (id),
    CONSTRAINT agent_works_tenant_id_create_idempotency_key_key UNIQUE (tenant_id, create_idempotency_key),
    CONSTRAINT agent_works_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE alert_episodes (
    tenant_id text NOT NULL,
    id uuid NOT NULL,
    fingerprint text NOT NULL,
    alert_name text NOT NULL,
    subject_ref text NOT NULL,
    state text NOT NULL,
    symptom_id uuid NOT NULL,
    opened_at timestamptz NOT NULL,
    last_event_at timestamptz NOT NULL,
    resolved_at timestamptz,
    reopen_count bigint DEFAULT 0 NOT NULL,
    flapping boolean DEFAULT false NOT NULL,
    version bigint NOT NULL,
    record jsonb NOT NULL,
    CONSTRAINT alert_episodes_reopen_count_check CHECK ((reopen_count >= 0)),
    CONSTRAINT alert_episodes_state_check CHECK ((state IN ('FIRING', 'RESOLVED'))),
    CONSTRAINT alert_episodes_version_check CHECK ((version > 0)),
    CONSTRAINT alert_episodes_pkey PRIMARY KEY (tenant_id, id)
);

CREATE TABLE alert_instances (
    tenant_id text NOT NULL,
    id uuid NOT NULL,
    inbox_id uuid NOT NULL,
    episode_id uuid,
    symptom_id uuid NOT NULL,
    fingerprint text,
    alert_name text NOT NULL,
    subject_ref text NOT NULL,
    event_type text NOT NULL,
    occurred_at timestamptz NOT NULL,
    observed_at timestamptz NOT NULL,
    record jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    CONSTRAINT alert_instances_event_type_check CHECK ((event_type IN ('alert.firing', 'alert.resolved'))),
    CONSTRAINT alert_instances_pkey PRIMARY KEY (tenant_id, id),
    CONSTRAINT alert_instances_tenant_id_inbox_id_key UNIQUE (tenant_id, inbox_id)
);

CREATE TABLE alert_symptoms (
    tenant_id text NOT NULL,
    id uuid NOT NULL,
    symptom_key text NOT NULL,
    subject_ref text NOT NULL,
    kind text NOT NULL,
    impact_scope text NOT NULL,
    state text NOT NULL,
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    active_episodes bigint NOT NULL,
    version bigint NOT NULL,
    record jsonb NOT NULL,
    CONSTRAINT alert_symptoms_active_episodes_check CHECK ((active_episodes >= 0)),
    CONSTRAINT alert_symptoms_state_check CHECK ((state IN ('FIRING', 'RESOLVED'))),
    CONSTRAINT alert_symptoms_version_check CHECK ((version > 0)),
    CONSTRAINT alert_symptoms_pkey PRIMARY KEY (tenant_id, id),
    CONSTRAINT alert_symptoms_tenant_id_symptom_key_key UNIQUE (tenant_id, symptom_key)
);

CREATE TABLE approval_decisions (
    tenant_id text NOT NULL,
    approval_request_id uuid NOT NULL,
    approver_id text NOT NULL,
    decision text NOT NULL,
    action_hash text NOT NULL,
    command_id uuid NOT NULL,
    decided_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT approval_decisions_decision_check CHECK ((decision IN ('APPROVE', 'REJECT'))),
    CONSTRAINT approval_decisions_pkey PRIMARY KEY (approval_request_id, approver_id)
);

CREATE TABLE approval_grants (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    approval_request_id uuid NOT NULL,
    action_hash text NOT NULL,
    max_uses integer DEFAULT 1 NOT NULL,
    used_count integer DEFAULT 0 NOT NULL,
    expires_at timestamptz NOT NULL,
    consumed_by_attempt_id uuid,
    CONSTRAINT approval_grants_check CHECK ((used_count <= max_uses)),
    CONSTRAINT approval_grants_approval_request_id_key UNIQUE (approval_request_id),
    CONSTRAINT approval_grants_pkey PRIMARY KEY (id)
);

CREATE TABLE approval_requests (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    action_intent_id uuid NOT NULL,
    required_approvals integer DEFAULT 1 NOT NULL,
    status text DEFAULT 'PENDING'::text NOT NULL,
    expires_at timestamptz NOT NULL,
    requested_event_seq bigint NOT NULL,
    decided_at timestamptz,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT approval_requests_required_approvals_check CHECK ((required_approvals >= 1)),
    CONSTRAINT approval_requests_status_check CHECK ((status IN ('PENDING', 'APPROVED', 'REJECTED', 'EXPIRED', 'SUPERSEDED', 'CONSUMED'))),
    CONSTRAINT approval_requests_pkey PRIMARY KEY (id),
    CONSTRAINT approval_requests_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE artifact_holds (
    tenant_id text NOT NULL,
    artifact_ref text NOT NULL,
    hold_id text NOT NULL,
    reason text NOT NULL,
    created_by text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    expires_at timestamptz,
    released_by text,
    released_at timestamptz,
    CONSTRAINT artifact_holds_pkey PRIMARY KEY (tenant_id, artifact_ref, hold_id)
);

CREATE TABLE artifact_objects (
    tenant_id text NOT NULL,
    artifact_ref text NOT NULL,
    status text DEFAULT 'ACTIVE'::text NOT NULL,
    lease_token bigint DEFAULT 0 NOT NULL,
    lease_expires_at timestamptz,
    next_attempt_at timestamptz,
    last_error text DEFAULT ''::text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT artifact_objects_status_check CHECK ((status IN ('ACTIVE', 'DELETING', 'DELETED'))),
    CONSTRAINT artifact_objects_pkey PRIMARY KEY (tenant_id, artifact_ref)
);

CREATE TABLE artifact_references (
    tenant_id text NOT NULL,
    artifact_ref text NOT NULL,
    referrer_type text NOT NULL,
    referrer_id text NOT NULL,
    referrer_version bigint NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT artifact_references_referrer_version_check CHECK ((referrer_version > 0)),
    CONSTRAINT artifact_references_pkey PRIMARY KEY (tenant_id, artifact_ref, referrer_type, referrer_id, referrer_version)
);

CREATE TABLE artifact_retention_policies (
    tenant_id text NOT NULL,
    artifact_ref text NOT NULL,
    policy_id text NOT NULL,
    retain_until timestamptz NOT NULL,
    CONSTRAINT artifact_retention_policies_pkey PRIMARY KEY (tenant_id, artifact_ref, policy_id)
);

CREATE TABLE capability_nodes (
    tenant_id text NOT NULL,
    ref text NOT NULL,
    kind text NOT NULL,
    name text NOT NULL,
    version text DEFAULT ''::text NOT NULL,
    owner text DEFAULT ''::text NOT NULL,
    source text DEFAULT ''::text NOT NULL,
    risk text DEFAULT ''::text NOT NULL,
    trust text DEFAULT ''::text NOT NULL,
    service_id text DEFAULT ''::text NOT NULL,
    labels jsonb DEFAULT '{}'::jsonb NOT NULL,
    synced_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT capability_nodes_kind_check CHECK ((kind IN ('tool', 'skill', 'mcp_server', 'plugin'))),
    CONSTRAINT capability_nodes_pkey PRIMARY KEY (tenant_id, ref)
);

CREATE TABLE capability_relations (
    tenant_id text NOT NULL,
    src_ref text NOT NULL,
    dst_ref text NOT NULL,
    relation text NOT NULL,
    source text NOT NULL,
    weight double precision DEFAULT 1 NOT NULL,
    attrs jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT capability_relations_relation_check CHECK ((relation IN ('provides', 'belongs_to', 'depends_on', 'alternative_to', 'composes', 'precedes', 'related_to'))),
    CONSTRAINT capability_relations_source_check CHECK ((source IN ('declared', 'derived'))),
    CONSTRAINT capability_relations_pkey PRIMARY KEY (tenant_id, src_ref, dst_ref, relation, source)
);

CREATE TABLE capacity_claims (
    device_key text NOT NULL,
    claim_key text NOT NULL,
    node_key text NOT NULL,
    units bigint NOT NULL,
    CONSTRAINT capacity_claims_units_check CHECK ((units > 0)),
    CONSTRAINT capacity_claims_pkey PRIMARY KEY (device_key, claim_key, node_key)
);

CREATE TABLE capacity_waiters (
    pool_key text NOT NULL,
    claim_key text NOT NULL,
    priority integer NOT NULL,
    queued_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    CONSTRAINT capacity_waiters_pkey PRIMARY KEY (pool_key, claim_key)
);

CREATE TABLE change_records (
    tenant_id text NOT NULL,
    change_id text NOT NULL,
    category text NOT NULL,
    source text NOT NULL,
    actor text,
    started_at timestamptz NOT NULL,
    ended_at timestamptz,
    record jsonb NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT change_records_category_check CHECK ((category IN ('release', 'config', 'topology', 'manual'))),
    CONSTRAINT change_records_pkey PRIMARY KEY (tenant_id, change_id)
);

CREATE TABLE change_subjects (
    tenant_id text NOT NULL,
    change_id text NOT NULL,
    subject_ref text NOT NULL,
    started_at timestamptz NOT NULL,
    CONSTRAINT change_subjects_pkey PRIMARY KEY (tenant_id, change_id, subject_ref)
);

CREATE TABLE cognitive_artifacts (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    step_id uuid NOT NULL,
    kind text NOT NULL,
    schema_version integer NOT NULL,
    artifact_ref text NOT NULL,
    artifact_hash text NOT NULL,
    context_snapshot_id uuid NOT NULL,
    source_refs jsonb DEFAULT '[]'::jsonb NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT cognitive_artifacts_pkey PRIMARY KEY (id)
);

CREATE TABLE compensation_scheduler_gate (
    id boolean NOT NULL,
    retirement_approved boolean DEFAULT false NOT NULL,
    CONSTRAINT compensation_scheduler_gate_id_check CHECK (id),
    CONSTRAINT compensation_scheduler_gate_pkey PRIMARY KEY (id)
);
INSERT INTO compensation_scheduler_gate (id) VALUES (TRUE);

CREATE TABLE consolidation_queue (
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    status text DEFAULT 'PENDING'::text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    claimed_until timestamptz,
    last_error text,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT consolidation_queue_status_check CHECK ((status IN ('PENDING', 'DONE', 'FAILED'))),
    CONSTRAINT consolidation_queue_pkey PRIMARY KEY (run_id)
);

CREATE TABLE context_snapshots (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    step_id uuid NOT NULL,
    profile_id text NOT NULL,
    profile_version bigint NOT NULL,
    working_memory_version bigint,
    incident_memory_version bigint,
    kv_versions jsonb DEFAULT '{}'::jsonb NOT NULL,
    memory_refs jsonb DEFAULT '[]'::jsonb NOT NULL,
    refs jsonb NOT NULL,
    compaction_epoch bigint DEFAULT 0 NOT NULL,
    context_hash text,
    manifest_ref text,
    created_at timestamptz DEFAULT now() NOT NULL,
    tool_schema_set_hash text,
    message_cursor bigint,
    CONSTRAINT context_snapshots_pkey PRIMARY KEY (id),
    CONSTRAINT context_snapshots_step_id_key UNIQUE (step_id),
    CONSTRAINT context_snapshots_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE conversation_branches (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    session_id uuid NOT NULL,
    parent_branch_id uuid,
    parent_message_cursor bigint,
    forked_from_checkpoint_id uuid,
    version bigint DEFAULT 0 NOT NULL,
    last_turn_seq bigint DEFAULT 0 NOT NULL,
    last_message_seq bigint DEFAULT 0 NOT NULL,
    active_turn_id uuid,
    created_by text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT conversation_branches_pkey PRIMARY KEY (id),
    CONSTRAINT conversation_branches_tenant_id_id_key UNIQUE (tenant_id, id),
    CONSTRAINT conversation_branches_tenant_id_session_id_id_key UNIQUE (tenant_id, session_id, id)
);

CREATE TABLE conversation_messages (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    session_id uuid NOT NULL,
    branch_id uuid NOT NULL,
    turn_id uuid NOT NULL,
    seq bigint NOT NULL,
    role text NOT NULL,
    content_ref text NOT NULL,
    content_hash text NOT NULL,
    message_kind text NOT NULL,
    source_step_id uuid,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT conversation_messages_role_check CHECK ((role IN ('system', 'developer', 'user', 'assistant', 'tool'))),
    CONSTRAINT conversation_messages_pkey PRIMARY KEY (id),
    CONSTRAINT conversation_messages_tenant_id_branch_id_seq_key UNIQUE (tenant_id, branch_id, seq)
);

CREATE TABLE conversation_sessions (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    created_by text NOT NULL,
    title text,
    profile_id text NOT NULL,
    status text DEFAULT 'ACTIVE'::text NOT NULL,
    default_branch_id uuid,
    incident_id uuid,
    create_idempotency_key text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    profile_version bigint DEFAULT 0 NOT NULL,
    CONSTRAINT conversation_sessions_status_check CHECK ((status IN ('ACTIVE', 'ARCHIVED', 'DELETED'))),
    CONSTRAINT conversation_sessions_pkey PRIMARY KEY (id),
    CONSTRAINT conversation_sessions_tenant_id_create_idempotency_key_key UNIQUE (tenant_id, create_idempotency_key),
    CONSTRAINT conversation_sessions_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE conversation_turns (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    session_id uuid NOT NULL,
    branch_id uuid NOT NULL,
    run_id uuid,
    seq bigint NOT NULL,
    input_ref text NOT NULL,
    input_hash text NOT NULL,
    input_message_cursor bigint,
    activated_at timestamptz,
    client_request_id text NOT NULL,
    created_by text NOT NULL,
    status text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT conversation_turns_status_check CHECK ((status IN ('ACCEPTED', 'QUEUED', 'RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED'))),
    CONSTRAINT conversation_turns_pkey PRIMARY KEY (id),
    CONSTRAINT conversation_turns_tenant_id_branch_id_client_request_id_key UNIQUE (tenant_id, branch_id, client_request_id),
    CONSTRAINT conversation_turns_tenant_id_branch_id_seq_key UNIQUE (tenant_id, branch_id, seq),
    CONSTRAINT conversation_turns_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE evaluation_cases (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    dataset_id uuid NOT NULL,
    case_key text NOT NULL,
    split text NOT NULL,
    service_id text NOT NULL,
    environment text NOT NULL,
    goal text NOT NULL,
    recording_ref text NOT NULL,
    ground_truth jsonb NOT NULL,
    allowed_tools jsonb NOT NULL,
    risk_labels jsonb DEFAULT '[]'::jsonb NOT NULL,
    occurred_at timestamptz NOT NULL,
    source_run_id uuid,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT evaluation_cases_split_check CHECK ((split IN ('train', 'holdout'))),
    CONSTRAINT evaluation_cases_dataset_id_case_key_key UNIQUE (dataset_id, case_key),
    CONSTRAINT evaluation_cases_pkey PRIMARY KEY (id)
);

CREATE TABLE evaluation_datasets (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    name text NOT NULL,
    version bigint NOT NULL,
    status text NOT NULL,
    manifest_hash text,
    created_by text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    frozen_at timestamptz,
    CONSTRAINT evaluation_datasets_status_check CHECK ((status IN ('DRAFT', 'FROZEN', 'ARCHIVED'))),
    CONSTRAINT evaluation_datasets_pkey PRIMARY KEY (id),
    CONSTRAINT evaluation_datasets_tenant_id_id_key UNIQUE (tenant_id, id),
    CONSTRAINT evaluation_datasets_tenant_id_name_version_key UNIQUE (tenant_id, name, version)
);

CREATE TABLE evaluation_runs (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    dataset_id uuid NOT NULL,
    profile_id text NOT NULL,
    profile_version bigint NOT NULL,
    split text NOT NULL,
    status text NOT NULL,
    metrics jsonb,
    report_ref text,
    created_by text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    finished_at timestamptz,
    CONSTRAINT evaluation_runs_status_check CHECK ((status IN ('RUNNING', 'SUCCEEDED', 'FAILED'))),
    CONSTRAINT evaluation_runs_pkey PRIMARY KEY (id),
    CONSTRAINT evaluation_runs_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE event_correlation_decisions (
    tenant_id text NOT NULL,
    inbox_id uuid NOT NULL,
    rule_name text,
    rule_version text,
    decision text NOT NULL,
    work_id uuid,
    detail jsonb NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT event_correlation_decisions_pkey PRIMARY KEY (tenant_id, inbox_id)
);

CREATE TABLE event_inbox (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    source text NOT NULL,
    external_event_id text NOT NULL,
    event_type text NOT NULL,
    subject_ref text NOT NULL,
    correlation_id text,
    dedup_key text,
    envelope jsonb NOT NULL,
    payload_ref text,
    payload_hash text,
    occurred_at timestamptz NOT NULL,
    observed_at timestamptz NOT NULL,
    received_at timestamptz NOT NULL,
    processing_state text DEFAULT 'NEW'::text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    last_error text,
    work_id uuid,
    decision text,
    updated_at timestamptz NOT NULL,
    payload_purged_at timestamptz,
    CONSTRAINT event_inbox_processing_state_check CHECK ((processing_state IN ('NEW', 'PROCESSED', 'IGNORED', 'FAILED', 'DEAD'))),
    CONSTRAINT event_inbox_pkey PRIMARY KEY (id),
    CONSTRAINT event_inbox_tenant_id_source_external_event_id_key UNIQUE (tenant_id, source, external_event_id)
);

CREATE TABLE event_sink_cursors (
    sink_id text NOT NULL,
    tx_id xid8 NOT NULL,
    global_seq bigint DEFAULT 0 NOT NULL,
    owner text,
    lease_until timestamptz,
    delivered bigint DEFAULT 0 NOT NULL,
    skipped bigint DEFAULT 0 NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT event_sink_cursors_pkey PRIMARY KEY (sink_id)
);

CREATE TABLE event_source_coverage (
    tenant_id text NOT NULL,
    source text NOT NULL,
    authority text DEFAULT ''::text NOT NULL,
    covered_from timestamptz,
    covered_through timestamptz,
    invalidated_through timestamptz,
    CONSTRAINT event_source_coverage_check CHECK (((covered_from IS NULL) = (covered_through IS NULL))),
    CONSTRAINT event_source_coverage_check1 CHECK ((covered_from <= covered_through)),
    CONSTRAINT event_source_coverage_pkey PRIMARY KEY (tenant_id, source)
);

CREATE TABLE evolution_candidates (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    profile_id text NOT NULL,
    base_version bigint NOT NULL,
    candidate_version bigint,
    candidate_spec_ref text NOT NULL,
    change_summary jsonb NOT NULL,
    rationale_refs jsonb DEFAULT '[]'::jsonb NOT NULL,
    base_evaluation_id uuid,
    evaluation_id uuid,
    gate_result jsonb,
    status text NOT NULL,
    proposed_by text NOT NULL,
    approved_by text,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT evolution_candidates_status_check CHECK ((status IN ('PROPOSED', 'EVALUATING', 'GATE_FAILED', 'PENDING_APPROVAL', 'APPROVED', 'REJECTED', 'ROLLED_OUT'))),
    CONSTRAINT evolution_candidates_pkey PRIMARY KEY (id),
    CONSTRAINT evolution_candidates_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE evolution_rollouts (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    profile_id text NOT NULL,
    from_version bigint NOT NULL,
    to_version bigint NOT NULL,
    candidate_id uuid,
    status text NOT NULL,
    traffic_percent numeric(5,2) DEFAULT 0 NOT NULL,
    guardrails jsonb NOT NULL,
    observations jsonb,
    approved_by text,
    started_at timestamptz,
    ended_at timestamptz,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT evolution_rollouts_status_check CHECK ((status IN ('PENDING_APPROVAL', 'CANARY', 'PROMOTED', 'ROLLED_BACK', 'QUARANTINED'))),
    CONSTRAINT evolution_rollouts_traffic_percent_check CHECK (((traffic_percent >= (0)::numeric) AND (traffic_percent <= (100)::numeric))),
    CONSTRAINT evolution_rollouts_pkey PRIMARY KEY (id),
    CONSTRAINT evolution_rollouts_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE experiences (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    incident_id uuid,
    run_id uuid NOT NULL,
    decision_id uuid,
    action_step_id uuid,
    outcome text NOT NULL,
    outcome_ref text,
    lessons_ref text NOT NULL,
    feedback_ref text,
    source_refs jsonb NOT NULL,
    quality_state text NOT NULL,
    extractor_version text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT experiences_quality_state_check CHECK ((quality_state IN ('UNVERIFIED', 'VERIFIED', 'DISPUTED'))),
    CONSTRAINT experiences_pkey PRIMARY KEY (id),
    CONSTRAINT experiences_tenant_id_id_key UNIQUE (tenant_id, id),
    CONSTRAINT experiences_tenant_id_run_id_extractor_version_key UNIQUE (tenant_id, run_id, extractor_version)
);

CREATE TABLE external_tool_effects (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    step_id uuid NOT NULL,
    idempotency_key text NOT NULL,
    target text NOT NULL,
    state text NOT NULL,
    external_operation_id text,
    last_check_at timestamptz,
    result_ref text,
    CONSTRAINT external_tool_effects_state_check CHECK ((state IN ('PREPARED', 'DISPATCHED', 'CONFIRMED', 'UNKNOWN', 'COMPENSATED'))),
    CONSTRAINT external_tool_effects_pkey PRIMARY KEY (id),
    CONSTRAINT external_tool_effects_tenant_id_idempotency_key_target_key UNIQUE (tenant_id, idempotency_key, target)
);

CREATE TABLE flow_inputs (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    flow_run_id uuid NOT NULL,
    node_id text NOT NULL,
    step_id uuid NOT NULL,
    actor_id text NOT NULL,
    value jsonb DEFAULT 'null'::jsonb NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT flow_inputs_pkey PRIMARY KEY (id),
    CONSTRAINT flow_inputs_tenant_id_flow_run_id_node_id_key UNIQUE (tenant_id, flow_run_id, node_id)
);

CREATE TABLE flow_node_runs (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    flow_run_id uuid NOT NULL,
    node_id text NOT NULL,
    node_type text DEFAULT ''::text NOT NULL,
    child_run_id uuid,
    status text DEFAULT 'PENDING'::text NOT NULL,
    output_ref text,
    output_hash text,
    error text,
    attempt integer DEFAULT 0 NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    generation integer DEFAULT 0 NOT NULL,
    CONSTRAINT flow_node_runs_generation_check CHECK ((generation >= 0)),
    CONSTRAINT flow_node_runs_status_check CHECK ((status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED', 'SKIPPED'))),
    CONSTRAINT flow_node_runs_generation_node_attempt_key UNIQUE (tenant_id, flow_run_id, generation, node_id, attempt),
    CONSTRAINT flow_node_runs_pkey PRIMARY KEY (id),
    CONSTRAINT flow_node_runs_tenant_id_child_run_id_key UNIQUE (tenant_id, child_run_id)
);

CREATE TABLE flow_runs (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    compiled_ref text NOT NULL,
    compiled_hash text NOT NULL,
    state jsonb DEFAULT '{}'::jsonb NOT NULL,
    status text DEFAULT 'RUNNING'::text NOT NULL,
    current_node text DEFAULT ''::text NOT NULL,
    depth integer DEFAULT 0 NOT NULL,
    child_runs integer DEFAULT 0 NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    generation integer DEFAULT 0 NOT NULL,
    CONSTRAINT flow_runs_generation_check CHECK ((generation >= 0)),
    CONSTRAINT flow_runs_status_check CHECK ((status IN ('RUNNING', 'WAITING_CHILDREN', 'WAITING_APPROVAL', 'WAITING_INPUT', 'COMPLETED', 'FAILED', 'CANCELLED'))),
    CONSTRAINT flow_runs_pkey PRIMARY KEY (id),
    CONSTRAINT flow_runs_tenant_id_id_key UNIQUE (tenant_id, id),
    CONSTRAINT flow_runs_tenant_id_run_id_key UNIQUE (tenant_id, run_id)
);

CREATE TABLE incidents (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    service_id text NOT NULL,
    environment text NOT NULL,
    status text NOT NULL,
    memory_version bigint DEFAULT 0 NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT incidents_pkey PRIMARY KEY (id),
    CONSTRAINT incidents_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE memory_shards (
    tenant_id text NOT NULL,
    memory_id uuid NOT NULL,
    shard_key text NOT NULL,
    weight double precision DEFAULT 1 NOT NULL,
    source text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT memory_shards_source_check CHECK ((source IN ('scope', 'capability', 'incident', 'run', 'declared'))),
    CONSTRAINT memory_shards_pkey PRIMARY KEY (tenant_id, memory_id, shard_key)
);

CREATE TABLE run_thoughts (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    step_id uuid NOT NULL,
    seq integer NOT NULL,
    kind text NOT NULL,
    summary text NOT NULL,
    detail_ref text DEFAULT ''::text NOT NULL,
    status text DEFAULT 'UNKNOWN'::text NOT NULL,
    confidence double precision,
    structured boolean DEFAULT false NOT NULL,
    attrs jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT run_thoughts_kind_check CHECK ((kind IN ('plan', 'observation', 'hypothesis', 'evidence', 'decision', 'action', 'verification', 'reflection', 'conclusion'))),
    CONSTRAINT run_thoughts_status_check CHECK ((status IN ('UNKNOWN', 'UNVERIFIED', 'VERIFIED', 'REFUTED', 'OK', 'FAILED'))),
    CONSTRAINT run_thoughts_pkey PRIMARY KEY (id),
    CONSTRAINT run_thoughts_tenant_id_id_key UNIQUE (tenant_id, id),
    CONSTRAINT run_thoughts_tenant_id_step_id_seq_key UNIQUE (tenant_id, step_id, seq)
);

CREATE TABLE service_dependencies (
    tenant_id text NOT NULL,
    service_id text NOT NULL,
    depends_on text NOT NULL,
    relation text DEFAULT 'calls'::text NOT NULL,
    CONSTRAINT service_dependencies_pkey PRIMARY KEY (tenant_id, service_id, depends_on)
);

CREATE TABLE step_capability_refs (
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    step_id uuid NOT NULL,
    capability_ref text NOT NULL,
    role text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT step_capability_refs_role_check CHECK ((role IN ('used', 'considered'))),
    CONSTRAINT step_capability_refs_pkey PRIMARY KEY (tenant_id, step_id, capability_ref, role)
);

CREATE TABLE step_memory_hits (
    tenant_id text NOT NULL,
    step_id uuid NOT NULL,
    memory_id uuid NOT NULL,
    memory_version bigint NOT NULL,
    score double precision NOT NULL,
    rank integer NOT NULL,
    CONSTRAINT step_memory_hits_pkey PRIMARY KEY (step_id, memory_id)
);

CREATE TABLE thought_refs (
    tenant_id text NOT NULL,
    thought_id uuid NOT NULL,
    ref text NOT NULL,
    relation text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT thought_refs_relation_check CHECK ((relation IN ('based_on', 'supports', 'refutes', 'uses', 'produced', 'cites'))),
    CONSTRAINT thought_refs_pkey PRIMARY KEY (tenant_id, thought_id, ref, relation)
);

CREATE TABLE incident_duties (
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    generation integer NOT NULL,
    state jsonb NOT NULL,
    next_at timestamptz,
    CONSTRAINT incident_duties_generation_check CHECK ((generation > 0)),
    CONSTRAINT incident_duties_pkey PRIMARY KEY (tenant_id, work_id)
);

CREATE TABLE incident_memory_events (
    tenant_id text NOT NULL,
    incident_id uuid NOT NULL,
    version bigint NOT NULL,
    event_type text NOT NULL,
    run_id uuid,
    step_id uuid,
    actor_type text NOT NULL,
    actor_id text,
    payload jsonb NOT NULL,
    trust text DEFAULT 'T2'::text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT incident_memory_events_event_type_check CHECK ((event_type IN ('evidence_added', 'hypothesis_updated', 'decision_recorded', 'action_taken', 'fact_confirmed'))),
    CONSTRAINT incident_memory_events_pkey PRIMARY KEY (incident_id, version)
);

CREATE TABLE memory_conflicts (
    tenant_id text NOT NULL,
    first_memory_id uuid NOT NULL,
    second_memory_id uuid NOT NULL,
    reason text NOT NULL,
    evidence_refs jsonb DEFAULT '[]'::jsonb NOT NULL,
    created_by text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    resolved_by text,
    resolved_at timestamptz,
    resolution text,
    CONSTRAINT memory_conflicts_check CHECK ((first_memory_id < second_memory_id)),
    CONSTRAINT memory_conflicts_pkey PRIMARY KEY (tenant_id, first_memory_id, second_memory_id)
);

CREATE TABLE memory_curation_proposals (
    tenant_id text NOT NULL,
    id uuid NOT NULL,
    status text NOT NULL,
    signature text NOT NULL,
    data jsonb NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    decided_at timestamptz,
    CONSTRAINT memory_curation_proposals_status_check CHECK ((status IN ('PENDING', 'APPLIED', 'DISMISSED', 'OUTDATED'))),
    CONSTRAINT memory_curation_proposals_pkey PRIMARY KEY (tenant_id, id),
    CONSTRAINT memory_curation_proposals_tenant_id_signature_key UNIQUE (tenant_id, signature)
);

CREATE TABLE memory_embeddings (
    tenant_id text NOT NULL,
    memory_id uuid NOT NULL,
    memory_version bigint NOT NULL,
    embedding_model text NOT NULL,
    dims integer NOT NULL,
    embedding real[] NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    embedding_version text NOT NULL,
    CONSTRAINT memory_embeddings_pkey PRIMARY KEY (tenant_id, memory_id, memory_version, embedding_model, embedding_version, dims)
);

CREATE TABLE memory_outcomes (
    tenant_id text NOT NULL,
    memory_id uuid NOT NULL,
    work_id text NOT NULL,
    verdict text NOT NULL,
    evaluation text DEFAULT ''::text NOT NULL,
    recorded_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT memory_outcomes_verdict_check CHECK ((verdict IN ('success', 'failure'))),
    CONSTRAINT memory_outcomes_pkey PRIMARY KEY (tenant_id, memory_id, work_id)
);

CREATE TABLE memory_verifications (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    memory_id uuid NOT NULL,
    memory_version bigint NOT NULL,
    evidence_refs jsonb NOT NULL,
    decision_ref text NOT NULL,
    outcome_ref text NOT NULL,
    input_hash text NOT NULL,
    verifier text NOT NULL,
    idempotency_key text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT memory_verifications_pkey PRIMARY KEY (id),
    CONSTRAINT memory_verifications_tenant_id_idempotency_key_key UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE model_request_attempts (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    model_request_id uuid NOT NULL,
    attempt_no integer NOT NULL,
    provider_id text NOT NULL,
    endpoint_id text NOT NULL,
    resolved_model_id text NOT NULL,
    resolved_model_version text NOT NULL,
    route_reason jsonb DEFAULT '{}'::jsonb NOT NULL,
    status text NOT NULL,
    provider_request_id text,
    response_ref text,
    finish_reason text,
    error_code text,
    ttft_ms bigint,
    started_at timestamptz DEFAULT now() NOT NULL,
    ended_at timestamptz,
    CONSTRAINT model_request_attempts_status_check CHECK ((status IN ('PREPARED', 'SENT', 'STREAMING', 'SUCCEEDED', 'FAILED', 'CANCELLED', 'OUTCOME_UNKNOWN'))),
    CONSTRAINT model_request_attempts_model_request_id_attempt_no_key UNIQUE (model_request_id, attempt_no),
    CONSTRAINT model_request_attempts_pkey PRIMARY KEY (id),
    CONSTRAINT model_request_attempts_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE model_requests (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    step_id uuid NOT NULL,
    step_attempt_id uuid NOT NULL,
    fence_token bigint NOT NULL,
    context_snapshot_id uuid NOT NULL,
    model_alias text NOT NULL,
    route_policy_id text NOT NULL,
    route_policy_version bigint NOT NULL,
    request_ref text NOT NULL,
    request_hash text NOT NULL,
    manifest_ref text NOT NULL,
    status text NOT NULL,
    max_output_tokens bigint NOT NULL,
    response_ref text,
    error_code text,
    created_at timestamptz DEFAULT now() NOT NULL,
    finished_at timestamptz,
    CONSTRAINT model_requests_status_check CHECK ((status IN ('QUEUED', 'INFLIGHT', 'SUCCEEDED', 'FAILED', 'CANCELLED', 'OUTCOME_UNKNOWN'))),
    CONSTRAINT model_requests_pkey PRIMARY KEY (id),
    CONSTRAINT model_requests_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE model_route_policies (
    policy_id text NOT NULL,
    version bigint NOT NULL,
    spec jsonb NOT NULL,
    spec_hash text NOT NULL,
    status text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT model_route_policies_pkey PRIMARY KEY (policy_id, version),
    CONSTRAINT model_route_policies_policy_id_spec_hash_key UNIQUE (policy_id, spec_hash)
);

CREATE TABLE model_stream_segments (
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    model_request_id uuid NOT NULL,
    segment_no integer NOT NULL,
    first_delta_seq bigint NOT NULL,
    last_delta_seq bigint NOT NULL,
    segment_ref text NOT NULL,
    segment_hash text NOT NULL,
    expires_at timestamptz NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT model_stream_segments_pkey PRIMARY KEY (model_request_id, segment_no)
);

CREATE TABLE model_usage_ledger (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    model_attempt_id uuid NOT NULL,
    usage_state text NOT NULL,
    revision integer NOT NULL,
    supersedes_id uuid,
    input_tokens bigint,
    output_tokens bigint,
    cached_input_tokens bigint,
    cache_write_tokens bigint,
    pricing_version text NOT NULL,
    estimated_cost_micros bigint,
    reconciled_cost_micros bigint,
    recorded_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT model_usage_ledger_usage_state_check CHECK ((usage_state IN ('ESTIMATED', 'REPORTED', 'RECONCILED', 'UNKNOWN'))),
    CONSTRAINT model_usage_ledger_model_attempt_id_revision_key UNIQUE (model_attempt_id, revision),
    CONSTRAINT model_usage_ledger_pkey PRIMARY KEY (id)
);

CREATE TABLE observability_queries (
    tenant_id text NOT NULL,
    id uuid NOT NULL,
    source_id text NOT NULL,
    work_id uuid,
    query_digest text NOT NULL,
    subject_ref text,
    time_start timestamptz NOT NULL,
    time_end timestamptz NOT NULL,
    result_status text NOT NULL,
    result_ref text,
    result_digest text,
    result_count bigint DEFAULT 0 NOT NULL,
    duration_ms bigint NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT observability_queries_pkey PRIMARY KEY (tenant_id, id)
);

CREATE TABLE observability_source_revisions (
    tenant_id text NOT NULL,
    source_id text NOT NULL,
    version bigint NOT NULL,
    spec jsonb NOT NULL,
    status text NOT NULL,
    actor_id text NOT NULL,
    reason text,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT observability_source_revisions_pkey PRIMARY KEY (tenant_id, source_id, version)
);

CREATE TABLE observability_sources (
    id text NOT NULL,
    tenant_id text NOT NULL,
    kind text NOT NULL,
    backend text NOT NULL,
    endpoint_ref text NOT NULL,
    credentials_ref text DEFAULT ''::text NOT NULL,
    environment text NOT NULL,
    spec jsonb NOT NULL,
    status text DEFAULT 'DISABLED'::text NOT NULL,
    version bigint DEFAULT 1 NOT NULL,
    health jsonb,
    created_at timestamptz DEFAULT now() NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT observability_sources_kind_check CHECK ((kind IN ('metrics', 'logs', 'traces', 'events', 'changes'))),
    CONSTRAINT observability_sources_status_check CHECK ((status IN ('ACTIVE', 'DEGRADED', 'DISABLED'))),
    CONSTRAINT observability_sources_pkey PRIMARY KEY (tenant_id, id)
);

CREATE TABLE outbox_messages (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    aggregate_id uuid NOT NULL,
    subject text NOT NULL,
    payload jsonb NOT NULL,
    publish_attempt integer DEFAULT 0 NOT NULL,
    next_retry_at timestamptz DEFAULT now() NOT NULL,
    claimed_until timestamptz,
    published_at timestamptz,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT outbox_messages_pkey PRIMARY KEY (id)
);

CREATE TABLE profile_channels (
    tenant_id text NOT NULL,
    profile_id text NOT NULL,
    active_version bigint NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT profile_channels_pkey PRIMARY KEY (tenant_id, profile_id)
);

CREATE TABLE reasoning_scores (
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    profile_id text NOT NULL,
    profile_version bigint NOT NULL,
    service text DEFAULT ''::text NOT NULL,
    outcome text NOT NULL,
    quality double precision NOT NULL,
    metrics jsonb NOT NULL,
    memory_ids text[] DEFAULT '{}'::text[] NOT NULL,
    scored_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT reasoning_scores_pkey PRIMARY KEY (tenant_id, run_id)
);

CREATE TABLE role_bindings (
    tenant_id text NOT NULL,
    principal_id text NOT NULL,
    role text NOT NULL,
    created_by text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT role_bindings_role_check CHECK ((role IN ('viewer', 'operator', 'approver', 'admin'))),
    CONSTRAINT role_bindings_pkey PRIMARY KEY (tenant_id, principal_id, role)
);

CREATE TABLE run_checkpoints (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    last_committed_step_seq bigint NOT NULL,
    last_event_seq bigint NOT NULL,
    profile_id text NOT NULL,
    profile_version bigint NOT NULL,
    context_snapshot_id uuid,
    message_cursor bigint,
    compaction_epoch bigint DEFAULT 0 NOT NULL,
    pending_refs jsonb DEFAULT '{}'::jsonb NOT NULL,
    workspace_snapshot_ref text,
    provider_state_ref text,
    manifest_ref text NOT NULL,
    manifest_hash text NOT NULL,
    replayable boolean DEFAULT true NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT run_checkpoints_pkey PRIMARY KEY (id),
    CONSTRAINT run_checkpoints_run_id_last_committed_step_seq_key UNIQUE (run_id, last_committed_step_seq),
    CONSTRAINT run_checkpoints_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE run_commands (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    idempotency_key text NOT NULL,
    command_type text NOT NULL,
    actor_id text NOT NULL,
    expected_version bigint,
    status text DEFAULT 'PENDING'::text NOT NULL,
    reject_reason text,
    run_version_after bigint,
    payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    applied_at timestamptz,
    CONSTRAINT run_commands_status_check CHECK ((status IN ('PENDING', 'APPLIED', 'REJECTED', 'EXPIRED'))),
    CONSTRAINT run_commands_pkey PRIMARY KEY (id),
    CONSTRAINT run_commands_tenant_id_id_key UNIQUE (tenant_id, id),
    CONSTRAINT run_commands_tenant_id_run_id_idempotency_key_key UNIQUE (tenant_id, run_id, idempotency_key)
);

CREATE TABLE run_events (
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    event_seq bigint NOT NULL,
    event_id uuid NOT NULL,
    step_id uuid,
    attempt_id uuid,
    event_type text NOT NULL,
    actor_type text NOT NULL,
    actor_id text,
    schema_version integer DEFAULT 1 NOT NULL,
    payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    payload_ref text,
    payload_hash text,
    trace_id text,
    occurred_at timestamptz NOT NULL,
    committed_at timestamptz DEFAULT now() NOT NULL,
    global_seq bigserial,
    tx_id xid8 DEFAULT pg_current_xact_id() NOT NULL,
    CONSTRAINT run_events_event_id_key UNIQUE (event_id),
    CONSTRAINT run_events_pkey PRIMARY KEY (run_id, event_seq)
);

CREATE TABLE run_feedback (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    actor_id text NOT NULL,
    root_cause_correct boolean,
    root_cause_label text,
    rating integer,
    notes text,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT run_feedback_rating_check CHECK (((rating >= 1) AND (rating <= 5))),
    CONSTRAINT run_feedback_pkey PRIMARY KEY (id),
    CONSTRAINT run_feedback_tenant_id_run_id_actor_id_key UNIQUE (tenant_id, run_id, actor_id)
);

CREATE TABLE runbooks (
    tenant_id text NOT NULL,
    id text NOT NULL,
    version integer NOT NULL,
    spec jsonb NOT NULL,
    status text DEFAULT 'DRAFT'::text NOT NULL,
    last_rehearsed_at timestamptz,
    executions bigint DEFAULT 0 NOT NULL,
    successes bigint DEFAULT 0 NOT NULL,
    unknown_effects bigint DEFAULT 0 NOT NULL,
    approvals jsonb,
    row_version bigint DEFAULT 1 NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT runbooks_status_check CHECK ((status IN ('DRAFT', 'ACTIVE', 'EXPIRED', 'RETIRED'))),
    CONSTRAINT runbooks_pkey PRIMARY KEY (tenant_id, id, version)
);

CREATE TABLE security_audit_log (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    actor_type text NOT NULL,
    actor_id text NOT NULL,
    action text NOT NULL,
    resource_type text NOT NULL,
    resource_id text,
    outcome text NOT NULL,
    details jsonb DEFAULT '{}'::jsonb NOT NULL,
    trace_id text,
    occurred_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT security_audit_log_outcome_check CHECK ((outcome IN ('allowed', 'denied', 'applied', 'rejected'))),
    CONSTRAINT security_audit_log_pkey PRIMARY KEY (id)
);

CREATE TABLE security_decision_audit (
    tenant_id text NOT NULL,
    decision_id text NOT NULL,
    request_id text NOT NULL,
    operation text NOT NULL,
    effect text NOT NULL,
    mode text NOT NULL,
    request_json jsonb NOT NULL,
    decision_json jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    CONSTRAINT security_decision_audit_pkey PRIMARY KEY (tenant_id, decision_id)
);

CREATE TABLE security_revocation_event (
    tenant_id text NOT NULL,
    id uuid NOT NULL,
    scope_type text NOT NULL,
    scope_id text NOT NULL,
    scope_version bigint NOT NULL,
    actor_id text NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL,
    CONSTRAINT security_revocation_event_scope_type_check CHECK ((scope_type IN ('tenant', 'subject', 'work', 'run'))),
    CONSTRAINT security_revocation_event_scope_version_check CHECK ((scope_version > 0)),
    CONSTRAINT security_revocation_event_pkey PRIMARY KEY (tenant_id, id)
);

CREATE TABLE security_revocation_request (
    tenant_id text NOT NULL,
    idempotency_key text NOT NULL,
    event_id uuid NOT NULL,
    created_at timestamptz NOT NULL,
    CONSTRAINT security_revocation_request_pkey PRIMARY KEY (tenant_id, idempotency_key)
);

CREATE TABLE security_revocation_scope (
    tenant_id text NOT NULL,
    scope_type text NOT NULL,
    scope_id text NOT NULL,
    version bigint NOT NULL,
    updated_at timestamptz NOT NULL,
    CONSTRAINT security_revocation_scope_scope_type_check CHECK ((scope_type IN ('tenant', 'subject', 'work', 'run'))),
    CONSTRAINT security_revocation_scope_version_check CHECK ((version >= 0)),
    CONSTRAINT security_revocation_scope_pkey PRIMARY KEY (tenant_id, scope_type, scope_id)
);

CREATE TABLE service_windows (
    tenant_id text NOT NULL,
    service_ref text NOT NULL,
    start_at timestamptz NOT NULL,
    payload jsonb NOT NULL,
    content_hash text NOT NULL,
    recorded_by text NOT NULL,
    recorded_at timestamptz NOT NULL,
    CONSTRAINT service_windows_pkey PRIMARY KEY (tenant_id, service_ref, start_at)
);

CREATE TABLE shared_capacity (
    device_key text NOT NULL,
    verified_at timestamptz NOT NULL,
    CONSTRAINT shared_capacity_pkey PRIMARY KEY (device_key)
);

CREATE TABLE source_reconcile_checkpoints (
    tenant_id text NOT NULL,
    source text NOT NULL,
    cursor text DEFAULT ''::text NOT NULL,
    owner text,
    fencing_token bigint DEFAULT 0 NOT NULL,
    lease_until timestamptz,
    next_retry_at timestamptz,
    last_error text,
    updated_at timestamptz NOT NULL,
    CONSTRAINT source_reconcile_checkpoints_pkey PRIMARY KEY (tenant_id, source)
);

CREATE TABLE step_attempts (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    step_id uuid NOT NULL,
    attempt_no integer NOT NULL,
    worker_id text NOT NULL,
    fence_token bigint NOT NULL,
    status text NOT NULL,
    idempotency_key text NOT NULL,
    started_at timestamptz DEFAULT now() NOT NULL,
    ended_at timestamptz,
    error_code text,
    error_message text,
    CONSTRAINT step_attempts_status_check CHECK ((status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT', 'CANCELLED', 'LOST', 'UNKNOWN'))),
    CONSTRAINT step_attempts_pkey PRIMARY KEY (id),
    CONSTRAINT step_attempts_step_id_attempt_no_key UNIQUE (step_id, attempt_no),
    CONSTRAINT step_attempts_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE step_output_revisions (
    step_id uuid NOT NULL,
    revision integer NOT NULL,
    tenant_id text NOT NULL,
    output_ref text NOT NULL,
    output_hash text NOT NULL,
    source text NOT NULL,
    command_id uuid,
    reason text,
    side_effects_reverted boolean DEFAULT false NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT step_output_revisions_source_check CHECK ((source IN ('EXECUTION', 'HUMAN_OVERRIDE'))),
    CONSTRAINT step_output_revisions_pkey PRIMARY KEY (step_id, revision)
);

CREATE TABLE tenant_extensions (
    tenant_id text NOT NULL,
    kind text NOT NULL,
    name text NOT NULL,
    spec jsonb NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    version bigint DEFAULT 1 NOT NULL,
    updated_by text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT tenant_extensions_kind_check CHECK ((kind IN ('mcp_server', 'http_tool', 'skill', 'model', 'web'))),
    CONSTRAINT tenant_extensions_pkey PRIMARY KEY (tenant_id, kind, name)
);

CREATE TABLE tenant_quotas (
    tenant_id text NOT NULL,
    max_active_runs integer DEFAULT 200 NOT NULL,
    max_queued_runs integer DEFAULT 2000 NOT NULL,
    max_running_steps integer DEFAULT 50 NOT NULL,
    llm_tokens_per_minute bigint DEFAULT 2000000 NOT NULL,
    llm_requests_per_minute integer DEFAULT 600 NOT NULL,
    llm_daily_budget_micros bigint DEFAULT 500000000 NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT tenant_quotas_pkey PRIMARY KEY (tenant_id)
);

CREATE TABLE tenant_tool_settings (
    tenant_id text NOT NULL,
    tool_name text NOT NULL,
    enabled boolean NOT NULL,
    updated_by text NOT NULL,
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT tenant_tool_settings_pkey PRIMARY KEY (tenant_id, tool_name)
);

CREATE TABLE trigger_dedup (
    tenant_id text NOT NULL,
    dedup_key text NOT NULL,
    claim_id uuid NOT NULL,
    run_id uuid,
    hits integer DEFAULT 1 NOT NULL,
    first_seen timestamptz DEFAULT now() NOT NULL,
    last_seen timestamptz DEFAULT now() NOT NULL,
    expires_at timestamptz NOT NULL,
    CONSTRAINT trigger_dedup_pkey PRIMARY KEY (tenant_id, dedup_key)
);

CREATE TABLE watch_firings (
    tenant_id text NOT NULL,
    watch_id uuid NOT NULL,
    firing_id text NOT NULL,
    work_id uuid NOT NULL,
    kind text NOT NULL,
    payload jsonb,
    fired_at timestamptz NOT NULL,
    CONSTRAINT watch_firings_pkey PRIMARY KEY (tenant_id, watch_id, firing_id)
);

CREATE TABLE work_actions (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    run_id uuid,
    stage_id text,
    generation integer NOT NULL,
    action_name text NOT NULL,
    action_version text NOT NULL,
    target_ref text NOT NULL,
    plan_hash text NOT NULL,
    intent_hash text NOT NULL,
    effect_key text NOT NULL,
    state text NOT NULL,
    record jsonb NOT NULL,
    version bigint DEFAULT 1 NOT NULL,
    dispatched_at timestamptz,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    review_until timestamptz,
    CONSTRAINT work_actions_state_check CHECK ((state IN ('PROPOSED', 'REJECTED', 'WAITING_APPROVAL', 'READY', 'DISPATCHED', 'APPLIED', 'FAILED', 'EFFECT_UNKNOWN', 'MANUAL_RECOVERY', 'VERIFYING', 'VERIFIED', 'DEGRADED', 'COMPENSATION_PENDING', 'COMPENSATED'))),
    CONSTRAINT work_actions_pkey PRIMARY KEY (id),
    CONSTRAINT work_actions_tenant_id_effect_key_key UNIQUE (tenant_id, effect_key),
    CONSTRAINT work_actions_tenant_id_id_key UNIQUE (tenant_id, id),
    CONSTRAINT work_actions_tenant_id_work_id_plan_hash_key UNIQUE (tenant_id, work_id, plan_hash)
);

CREATE TABLE work_run_links (
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    run_id uuid NOT NULL,
    role text NOT NULL,
    phase text NOT NULL,
    stage_id text,
    agent_role text,
    generation integer NOT NULL,
    required boolean DEFAULT true NOT NULL,
    status text,
    created_at timestamptz NOT NULL,
    cost_micros bigint DEFAULT 0 NOT NULL,
    outcome text,
    finished_at timestamptz,
    evidence_refs jsonb,
    CONSTRAINT work_run_links_role_check CHECK ((role IN ('owner', 'evidence'))),
    CONSTRAINT work_run_links_pkey PRIMARY KEY (tenant_id, work_id, run_id)
);

CREATE TABLE work_commands (
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    idempotency_key text NOT NULL,
    command_type text NOT NULL,
    request_hash text NOT NULL,
    actor_id text,
    expected_version bigint,
    result jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    CONSTRAINT work_commands_pkey PRIMARY KEY (tenant_id, work_id, idempotency_key)
);

CREATE TABLE work_correlations (
    tenant_id text NOT NULL,
    group_key text NOT NULL,
    work_id uuid NOT NULL,
    rule text NOT NULL,
    hits integer DEFAULT 1 NOT NULL,
    first_seen timestamptz NOT NULL,
    last_seen timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    CONSTRAINT work_correlations_pkey PRIMARY KEY (tenant_id, group_key)
);

CREATE TABLE work_dependencies (
    tenant_id text NOT NULL,
    parent_work_id uuid NOT NULL,
    child_work_id uuid NOT NULL,
    dependency_kind text NOT NULL,
    predicate_ref text,
    required boolean DEFAULT true NOT NULL,
    satisfied_at timestamptz,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT work_dependencies_check CHECK ((parent_work_id <> child_work_id)),
    CONSTRAINT work_dependencies_dependency_kind_check CHECK ((dependency_kind IN ('after_success', 'after_terminal', 'after_signal'))),
    CONSTRAINT work_dependencies_pkey PRIMARY KEY (tenant_id, parent_work_id, child_work_id)
);

CREATE TABLE work_events (
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    event_seq bigint NOT NULL,
    event_id uuid NOT NULL,
    type text NOT NULL,
    actor_type text NOT NULL,
    actor_id text,
    causation_id text,
    payload jsonb,
    occurred_at timestamptz NOT NULL,
    correlation_id text,
    correlation_key text,
    received_at timestamptz,
    CONSTRAINT work_events_pkey PRIMARY KEY (tenant_id, work_id, event_seq),
    CONSTRAINT work_events_tenant_id_event_id_key UNIQUE (tenant_id, event_id)
);

CREATE TABLE work_evidence (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    source_type text NOT NULL,
    source_ref text NOT NULL,
    content_hash text NOT NULL,
    supersedes uuid,
    record jsonb NOT NULL,
    captured_at timestamptz NOT NULL,
    CONSTRAINT work_evidence_pkey PRIMARY KEY (id),
    CONSTRAINT work_evidence_tenant_id_id_key UNIQUE (tenant_id, id),
    CONSTRAINT work_evidence_tenant_id_work_id_content_hash_key UNIQUE (tenant_id, work_id, content_hash)
);

CREATE TABLE work_findings (
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    finding_id uuid NOT NULL,
    run_id uuid NOT NULL,
    role text NOT NULL,
    hypothesis_key text,
    verdict text NOT NULL,
    statement text NOT NULL,
    evidence_refs jsonb NOT NULL,
    record jsonb NOT NULL,
    payload_hash text NOT NULL,
    created_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT work_findings_verdict_check CHECK ((verdict IN ('supported', 'refuted', 'insufficient', 'contested'))),
    CONSTRAINT work_findings_pkey PRIMARY KEY (tenant_id, finding_id),
    CONSTRAINT work_findings_tenant_id_work_id_payload_hash_key UNIQUE (tenant_id, work_id, payload_hash)
);

CREATE TABLE work_goals (
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    generation integer NOT NULL,
    goal jsonb NOT NULL,
    goal_hash text NOT NULL,
    reason text,
    actor_id text,
    created_at timestamptz NOT NULL,
    CONSTRAINT work_goals_pkey PRIMARY KEY (tenant_id, work_id, generation)
);

CREATE TABLE work_hypotheses (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    hyp_key text NOT NULL,
    status text NOT NULL,
    record jsonb NOT NULL,
    version bigint DEFAULT 1 NOT NULL,
    updated_at timestamptz NOT NULL,
    CONSTRAINT work_hypotheses_status_check CHECK ((status IN ('OPEN', 'SUPPORTED', 'REFUTED', 'CHALLENGED', 'INCONCLUSIVE'))),
    CONSTRAINT work_hypotheses_pkey PRIMARY KEY (id),
    CONSTRAINT work_hypotheses_tenant_id_work_id_hyp_key_key UNIQUE (tenant_id, work_id, hyp_key)
);

CREATE TABLE work_outbox_messages (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    subject text NOT NULL,
    payload jsonb NOT NULL,
    publish_attempt integer DEFAULT 0 NOT NULL,
    next_retry_at timestamptz NOT NULL,
    claimed_until timestamptz,
    published_at timestamptz,
    created_at timestamptz NOT NULL,
    CONSTRAINT work_outbox_messages_pkey PRIMARY KEY (id)
);

CREATE TABLE work_outcomes (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    spec_hash text NOT NULL,
    verdict text NOT NULL,
    raw_verdict text NOT NULL,
    stage_id text,
    generation integer NOT NULL,
    evaluation jsonb NOT NULL,
    evaluated_at timestamptz NOT NULL,
    CONSTRAINT work_outcomes_verdict_check CHECK ((verdict IN ('SATISFIED', 'NOT_SATISFIED', 'INCONCLUSIVE', 'UNKNOWN'))),
    CONSTRAINT work_outcomes_pkey PRIMARY KEY (id),
    CONSTRAINT work_outcomes_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE work_revocations (
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    generation integer NOT NULL,
    source_work_id uuid NOT NULL,
    source_generation integer NOT NULL,
    created_at timestamptz NOT NULL,
    next_attempt_at timestamptz NOT NULL,
    completed_at timestamptz,
    CONSTRAINT work_revocations_pkey PRIMARY KEY (tenant_id, work_id, generation)
);

CREATE TABLE work_subject_links (
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    subject_kind text NOT NULL,
    subject_id text NOT NULL,
    created_at timestamptz NOT NULL,
    CONSTRAINT work_subject_links_pkey PRIMARY KEY (tenant_id, work_id, subject_kind, subject_id)
);

CREATE TABLE work_watches (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    work_id uuid NOT NULL,
    mode text NOT NULL,
    predicate jsonb,
    subjects jsonb,
    purpose text,
    generation integer NOT NULL,
    cursor text,
    status text DEFAULT 'ACTIVE'::text NOT NULL,
    fired_by text,
    checks integer DEFAULT 0 NOT NULL,
    interval_ms bigint DEFAULT 0 NOT NULL,
    not_before timestamptz NOT NULL,
    next_check_at timestamptz,
    deadline timestamptz,
    version bigint DEFAULT 1 NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    CONSTRAINT work_watches_mode_check CHECK ((mode IN ('event', 'time', 'either', 'periodic', 'approval'))),
    CONSTRAINT work_watches_status_check CHECK ((status IN ('ACTIVE', 'FIRED', 'EXPIRED', 'CANCELLED'))),
    CONSTRAINT work_watches_pkey PRIMARY KEY (id),
    CONSTRAINT work_watches_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE TABLE world_collector_health (
    tenant_id text NOT NULL,
    collector text NOT NULL,
    last_success_at timestamptz,
    last_attempt_at timestamptz,
    last_full_sync timestamptz,
    last_error text,
    error_count bigint DEFAULT 0 NOT NULL,
    max_age_ms bigint DEFAULT 0 NOT NULL,
    watch_cursor text,
    source_version text,
    updated_at timestamptz DEFAULT now() NOT NULL,
    CONSTRAINT world_collector_health_pkey PRIMARY KEY (tenant_id, collector)
);

CREATE TABLE world_entities (
    tenant_id text NOT NULL,
    ref text NOT NULL,
    kind text NOT NULL,
    attributes jsonb DEFAULT '{}'::jsonb NOT NULL,
    source text NOT NULL,
    version bigint DEFAULT 1 NOT NULL,
    updated_at timestamptz NOT NULL,
    CONSTRAINT world_entities_pkey PRIMARY KEY (tenant_id, ref)
);

CREATE TABLE world_facts (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    subject_ref text NOT NULL,
    predicate text NOT NULL,
    value text NOT NULL,
    source text NOT NULL,
    trust_tier text NOT NULL,
    valid_from timestamptz NOT NULL,
    valid_to timestamptz,
    observed_at timestamptz NOT NULL,
    closed_observed_at timestamptz,
    confirmed_at timestamptz,
    expires_at timestamptz,
    evidence_ref text,
    confidence double precision DEFAULT 1 NOT NULL,
    CONSTRAINT world_facts_check CHECK (((valid_to IS NULL) OR (valid_to > valid_from))),
    CONSTRAINT world_facts_pkey PRIMARY KEY (id)
);

CREATE TABLE world_relations (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    from_ref text NOT NULL,
    relation_type text NOT NULL,
    to_ref text NOT NULL,
    source text NOT NULL,
    valid_from timestamptz NOT NULL,
    valid_to timestamptz,
    observed_at timestamptz NOT NULL,
    closed_observed_at timestamptz,
    CONSTRAINT world_relations_check CHECK (((valid_to IS NULL) OR (valid_to > valid_from))),
    CONSTRAINT world_relations_pkey PRIMARY KEY (id)
);

CREATE TABLE world_snapshots (
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    as_of timestamptz NOT NULL,
    known_at timestamptz NOT NULL,
    subjects jsonb NOT NULL,
    body jsonb NOT NULL,
    digest text NOT NULL,
    created_at timestamptz NOT NULL,
    CONSTRAINT world_snapshots_pkey PRIMARY KEY (id),
    CONSTRAINT world_snapshots_tenant_id_id_key UNIQUE (tenant_id, id)
);

CREATE FUNCTION approve_compensation_scheduler_retirement() RETURNS boolean
    LANGUAGE plpgsql SECURITY DEFINER
    AS $$
DECLARE
  approved BOOLEAN;
BEGIN
  IF nullif(current_setting('app.tenant_id', true), '') IS NOT NULL THEN
    RAISE EXCEPTION 'scheduler retirement requires an unscoped session';
  END IF;
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'scheduler retirement requires read committed isolation';
  END IF;
  SELECT retirement_approved INTO STRICT approved
    FROM compensation_scheduler_gate WHERE id FOR UPDATE;
  IF approved THEN
    RETURN TRUE;
  END IF;
  IF EXISTS (SELECT 1 FROM work_actions WHERE compensation_requires_scheduler(state, record)) THEN
    RETURN FALSE;
  END IF;
  UPDATE compensation_scheduler_gate SET retirement_approved = TRUE WHERE id;
  RETURN TRUE;
END $$;

CREATE FUNCTION compensation_requires_scheduler(state text, record jsonb) RETURNS boolean
    LANGUAGE sql IMMUTABLE
    AS $$
  SELECT nullif(record->>'restore_effect_key', '') IS NOT NULL
    AND state NOT IN ('REJECTED', 'FAILED', 'VERIFIED', 'DEGRADED', 'COMPENSATED')
$$;

CREATE FUNCTION fence_compensation_scheduler_retirement() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER
    AS $$
DECLARE
  approved BOOLEAN;
BEGIN
  IF NOT compensation_requires_scheduler(NEW.state, NEW.record) THEN
    RETURN NEW;
  END IF;
  IF TG_OP = 'UPDATE' THEN
    IF compensation_requires_scheduler(OLD.state, OLD.record) THEN
      RETURN NEW;
    END IF;
  END IF;
  SELECT retirement_approved INTO STRICT approved
    FROM compensation_scheduler_gate WHERE id FOR SHARE;
  IF approved THEN
    RAISE EXCEPTION 'compatible compensation scheduler retirement approved'
      USING ERRCODE = '23514', CONSTRAINT = 'compensation_scheduler_retirement';
  END IF;
  RETURN NEW;
END $$;

CREATE FUNCTION harness_check_run_tenant() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
  scope TEXT := current_setting('app.tenant_id', true);
  other TEXT;
BEGIN
  IF NEW.run_id IS NULL THEN
    RETURN NEW;
  END IF;
  PERFORM set_config('app.tenant_id', '', true);
  SELECT r.tenant_id INTO other FROM agent_runs r WHERE r.id = NEW.run_id AND r.tenant_id <> NEW.tenant_id LIMIT 1;
  PERFORM set_config('app.tenant_id', coalesce(scope, ''), true);
  IF other IS NOT NULL THEN
    RAISE EXCEPTION 'run % belongs to another tenant', NEW.run_id USING ERRCODE = '23514';
  END IF;
  RETURN NEW;
END $$;

CREATE FUNCTION harness_tenant_visible(t text) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
  SELECT coalesce(nullif(current_setting('app.tenant_id', true), ''), t) = t
$$;

CREATE FUNCTION maintain_event_source_coverage() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    INSERT INTO event_source_coverage (tenant_id, source, invalidated_through)
      VALUES (OLD.tenant_id, OLD.source, OLD.occurred_at)
      ON CONFLICT (tenant_id, source) DO UPDATE SET invalidated_through=GREATEST(
        event_source_coverage.invalidated_through, excluded.invalidated_through);
    RETURN OLD;
  END IF;
  UPDATE event_source_coverage SET covered_from=NULL, covered_through=NULL,
      invalidated_through=GREATEST(invalidated_through, covered_through)
    WHERE tenant_id=NEW.tenant_id AND source=NEW.source
      AND NEW.occurred_at BETWEEN covered_from AND covered_through;
  RETURN NEW;
END $$;

CREATE FUNCTION protect_action_compensation_binding() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF TG_OP = 'UPDATE' THEN
    IF nullif(OLD.record->>'restore_effect_key', '') IS NOT NULL AND (
      OLD.record->>'restore_effect_key' IS DISTINCT FROM NEW.record->>'restore_effect_key' OR
      OLD.record->>'compensates_id' IS DISTINCT FROM NEW.record->>'compensates_id'
    ) THEN
      RAISE EXCEPTION 'cannot replace an action compensation binding' USING ERRCODE = '23514';
    END IF;
  END IF;

  IF nullif(NEW.record->>'compensates_id', '') IS NOT NULL
    AND nullif(NEW.record->>'restore_effect_key', '') IS NULL THEN
    IF TG_OP = 'INSERT' THEN
      RAISE EXCEPTION 'new compensation requires a provider effect binding' USING ERRCODE = '23514';
    ELSIF NEW.state = 'DISPATCHED' AND OLD.state <> 'DISPATCHED' THEN
      RAISE EXCEPTION 'dispatching compensation requires a provider effect binding' USING ERRCODE = '23514';
    END IF;
  END IF;
  RETURN NEW;
END $$;

REVOKE EXECUTE ON FUNCTION approve_compensation_scheduler_retirement() FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION fence_compensation_scheduler_retirement() FROM PUBLIC;

DO $$
DECLARE
  app_schema text := current_schema();
BEGIN
  EXECUTE format('ALTER FUNCTION fence_compensation_scheduler_retirement() SET search_path TO pg_catalog, %I, pg_temp', app_schema);
  EXECUTE format('ALTER FUNCTION approve_compensation_scheduler_retirement() SET search_path TO pg_catalog, %I, pg_temp', app_schema);
END $$;

ALTER TABLE action_intents ADD CONSTRAINT action_intents_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE action_intents ADD CONSTRAINT action_intents_tenant_id_step_id_fkey
    FOREIGN KEY (tenant_id, step_id) REFERENCES agent_steps(tenant_id, id);

ALTER TABLE admission_reservations ADD CONSTRAINT admission_reservations_tenant_id_queue_resource_fkey
    FOREIGN KEY (tenant_id, queue, resource) REFERENCES admission_budgets(tenant_id, queue, resource);

ALTER TABLE agent_memories ADD CONSTRAINT agent_memories_supersedes_tenant_fk
    FOREIGN KEY (tenant_id, superseded_by) REFERENCES agent_memories(tenant_id, id);

ALTER TABLE agent_memory_acl ADD CONSTRAINT agent_memory_acl_tenant_id_memory_id_fkey
    FOREIGN KEY (tenant_id, memory_id) REFERENCES agent_memories(tenant_id, id) ON DELETE CASCADE;

ALTER TABLE agent_memory_versions ADD CONSTRAINT agent_memory_versions_tenant_id_memory_id_fkey
    FOREIGN KEY (tenant_id, memory_id) REFERENCES agent_memories(tenant_id, id);

ALTER TABLE agent_runs ADD CONSTRAINT agent_runs_tenant_id_branch_id_fkey
    FOREIGN KEY (tenant_id, branch_id) REFERENCES conversation_branches(tenant_id, id);

ALTER TABLE agent_runs ADD CONSTRAINT agent_runs_tenant_id_context_snapshot_id_fkey
    FOREIGN KEY (tenant_id, context_snapshot_id) REFERENCES context_snapshots(tenant_id, id) DEFERRABLE INITIALLY DEFERRED;

ALTER TABLE agent_runs ADD CONSTRAINT agent_runs_tenant_id_forked_from_checkpoint_id_fkey
    FOREIGN KEY (tenant_id, forked_from_checkpoint_id) REFERENCES run_checkpoints(tenant_id, id);

ALTER TABLE agent_runs ADD CONSTRAINT agent_runs_tenant_id_incident_id_fkey
    FOREIGN KEY (tenant_id, incident_id) REFERENCES incidents(tenant_id, id);

ALTER TABLE agent_runs ADD CONSTRAINT agent_runs_tenant_id_profile_id_profile_version_fkey
    FOREIGN KEY (tenant_id, profile_id, profile_version) REFERENCES agent_profiles(tenant_id, profile_id, version);

ALTER TABLE agent_runs ADD CONSTRAINT agent_runs_tenant_id_rollout_id_fkey
    FOREIGN KEY (tenant_id, rollout_id) REFERENCES evolution_rollouts(tenant_id, id);

ALTER TABLE agent_runs ADD CONSTRAINT agent_runs_tenant_id_session_id_fkey
    FOREIGN KEY (tenant_id, session_id) REFERENCES conversation_sessions(tenant_id, id);

ALTER TABLE agent_runs ADD CONSTRAINT agent_runs_tenant_id_turn_id_fkey
    FOREIGN KEY (tenant_id, turn_id) REFERENCES conversation_turns(tenant_id, id) DEFERRABLE INITIALLY DEFERRED;

ALTER TABLE agent_steps ADD CONSTRAINT agent_steps_tenant_id_context_snapshot_id_fkey
    FOREIGN KEY (tenant_id, context_snapshot_id) REFERENCES context_snapshots(tenant_id, id) DEFERRABLE INITIALLY DEFERRED;

ALTER TABLE agent_steps ADD CONSTRAINT agent_steps_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE alert_episodes ADD CONSTRAINT alert_episodes_tenant_id_symptom_id_fkey
    FOREIGN KEY (tenant_id, symptom_id) REFERENCES alert_symptoms(tenant_id, id);

ALTER TABLE alert_instances ADD CONSTRAINT alert_instances_tenant_id_symptom_id_fkey
    FOREIGN KEY (tenant_id, symptom_id) REFERENCES alert_symptoms(tenant_id, id);

ALTER TABLE approval_decisions ADD CONSTRAINT approval_decisions_tenant_id_approval_request_id_fkey
    FOREIGN KEY (tenant_id, approval_request_id) REFERENCES approval_requests(tenant_id, id);

ALTER TABLE approval_decisions ADD CONSTRAINT approval_decisions_tenant_id_command_id_fkey
    FOREIGN KEY (tenant_id, command_id) REFERENCES run_commands(tenant_id, id);

ALTER TABLE approval_grants ADD CONSTRAINT approval_grants_tenant_id_approval_request_id_fkey
    FOREIGN KEY (tenant_id, approval_request_id) REFERENCES approval_requests(tenant_id, id);

ALTER TABLE approval_requests ADD CONSTRAINT approval_requests_tenant_id_action_intent_id_fkey
    FOREIGN KEY (tenant_id, action_intent_id) REFERENCES action_intents(tenant_id, id);

ALTER TABLE artifact_holds ADD CONSTRAINT artifact_holds_tenant_id_artifact_ref_fkey
    FOREIGN KEY (tenant_id, artifact_ref) REFERENCES artifact_objects(tenant_id, artifact_ref);

ALTER TABLE artifact_references ADD CONSTRAINT artifact_references_tenant_id_artifact_ref_fkey
    FOREIGN KEY (tenant_id, artifact_ref) REFERENCES artifact_objects(tenant_id, artifact_ref);

ALTER TABLE artifact_retention_policies ADD CONSTRAINT artifact_retention_policies_tenant_id_artifact_ref_fkey
    FOREIGN KEY (tenant_id, artifact_ref) REFERENCES artifact_objects(tenant_id, artifact_ref);

ALTER TABLE capacity_claims ADD CONSTRAINT capacity_claims_device_key_fkey
    FOREIGN KEY (device_key) REFERENCES shared_capacity(device_key);

ALTER TABLE change_subjects ADD CONSTRAINT change_subjects_tenant_id_change_id_fkey
    FOREIGN KEY (tenant_id, change_id) REFERENCES change_records(tenant_id, change_id) ON DELETE CASCADE;

ALTER TABLE cognitive_artifacts ADD CONSTRAINT cognitive_artifacts_tenant_id_context_snapshot_id_fkey
    FOREIGN KEY (tenant_id, context_snapshot_id) REFERENCES context_snapshots(tenant_id, id);

ALTER TABLE cognitive_artifacts ADD CONSTRAINT cognitive_artifacts_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE cognitive_artifacts ADD CONSTRAINT cognitive_artifacts_tenant_id_step_id_fkey
    FOREIGN KEY (tenant_id, step_id) REFERENCES agent_steps(tenant_id, id);

ALTER TABLE consolidation_queue ADD CONSTRAINT consolidation_queue_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE context_snapshots ADD CONSTRAINT context_snapshots_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE context_snapshots ADD CONSTRAINT context_snapshots_tenant_id_step_id_fkey
    FOREIGN KEY (tenant_id, step_id) REFERENCES agent_steps(tenant_id, id);

ALTER TABLE conversation_branches ADD CONSTRAINT conversation_branches_tenant_id_active_turn_id_fkey
    FOREIGN KEY (tenant_id, active_turn_id) REFERENCES conversation_turns(tenant_id, id) DEFERRABLE INITIALLY DEFERRED;

ALTER TABLE conversation_branches ADD CONSTRAINT conversation_branches_tenant_id_forked_from_checkpoint_id_fkey
    FOREIGN KEY (tenant_id, forked_from_checkpoint_id) REFERENCES run_checkpoints(tenant_id, id);

ALTER TABLE conversation_branches ADD CONSTRAINT conversation_branches_tenant_id_parent_branch_id_fkey
    FOREIGN KEY (tenant_id, parent_branch_id) REFERENCES conversation_branches(tenant_id, id);

ALTER TABLE conversation_branches ADD CONSTRAINT conversation_branches_tenant_id_session_id_fkey
    FOREIGN KEY (tenant_id, session_id) REFERENCES conversation_sessions(tenant_id, id);

ALTER TABLE conversation_messages ADD CONSTRAINT conversation_messages_tenant_id_session_id_branch_id_fkey
    FOREIGN KEY (tenant_id, session_id, branch_id) REFERENCES conversation_branches(tenant_id, session_id, id);

ALTER TABLE conversation_messages ADD CONSTRAINT conversation_messages_tenant_id_turn_id_fkey
    FOREIGN KEY (tenant_id, turn_id) REFERENCES conversation_turns(tenant_id, id);

ALTER TABLE conversation_sessions ADD CONSTRAINT conversation_sessions_tenant_id_default_branch_id_fkey
    FOREIGN KEY (tenant_id, default_branch_id) REFERENCES conversation_branches(tenant_id, id) DEFERRABLE INITIALLY DEFERRED;

ALTER TABLE conversation_turns ADD CONSTRAINT conversation_turns_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE conversation_turns ADD CONSTRAINT conversation_turns_tenant_id_session_id_branch_id_fkey
    FOREIGN KEY (tenant_id, session_id, branch_id) REFERENCES conversation_branches(tenant_id, session_id, id);

ALTER TABLE evaluation_cases ADD CONSTRAINT evaluation_cases_tenant_id_dataset_id_fkey
    FOREIGN KEY (tenant_id, dataset_id) REFERENCES evaluation_datasets(tenant_id, id);

ALTER TABLE evaluation_runs ADD CONSTRAINT evaluation_runs_tenant_id_dataset_id_fkey
    FOREIGN KEY (tenant_id, dataset_id) REFERENCES evaluation_datasets(tenant_id, id);

ALTER TABLE evaluation_runs ADD CONSTRAINT evaluation_runs_tenant_id_profile_id_profile_version_fkey
    FOREIGN KEY (tenant_id, profile_id, profile_version) REFERENCES agent_profiles(tenant_id, profile_id, version);

ALTER TABLE evolution_candidates ADD CONSTRAINT evolution_candidates_tenant_id_profile_id_base_version_fkey
    FOREIGN KEY (tenant_id, profile_id, base_version) REFERENCES agent_profiles(tenant_id, profile_id, version);

ALTER TABLE evolution_rollouts ADD CONSTRAINT evolution_rollouts_tenant_id_candidate_id_fkey
    FOREIGN KEY (tenant_id, candidate_id) REFERENCES evolution_candidates(tenant_id, id);

ALTER TABLE evolution_rollouts ADD CONSTRAINT evolution_rollouts_tenant_id_profile_id_to_version_fkey
    FOREIGN KEY (tenant_id, profile_id, to_version) REFERENCES agent_profiles(tenant_id, profile_id, version);

ALTER TABLE experiences ADD CONSTRAINT experiences_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE external_tool_effects ADD CONSTRAINT external_tool_effects_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE external_tool_effects ADD CONSTRAINT external_tool_effects_tenant_id_step_id_fkey
    FOREIGN KEY (tenant_id, step_id) REFERENCES agent_steps(tenant_id, id);

ALTER TABLE agent_runs ADD CONSTRAINT fk_run_parent
    FOREIGN KEY (tenant_id, parent_run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE agent_runs ADD CONSTRAINT fk_run_parent_step
    FOREIGN KEY (tenant_id, parent_step_id) REFERENCES agent_steps(tenant_id, id);

ALTER TABLE flow_inputs ADD CONSTRAINT flow_inputs_tenant_id_flow_run_id_fkey
    FOREIGN KEY (tenant_id, flow_run_id) REFERENCES flow_runs(tenant_id, id);

ALTER TABLE flow_inputs ADD CONSTRAINT flow_inputs_tenant_id_step_id_fkey
    FOREIGN KEY (tenant_id, step_id) REFERENCES agent_steps(tenant_id, id);

ALTER TABLE flow_node_runs ADD CONSTRAINT flow_node_runs_tenant_id_child_run_id_fkey
    FOREIGN KEY (tenant_id, child_run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE flow_node_runs ADD CONSTRAINT flow_node_runs_tenant_id_flow_run_id_fkey
    FOREIGN KEY (tenant_id, flow_run_id) REFERENCES flow_runs(tenant_id, id);

ALTER TABLE flow_runs ADD CONSTRAINT flow_runs_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE incident_duties ADD CONSTRAINT incident_duties_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE incident_memory_events ADD CONSTRAINT incident_memory_events_tenant_id_incident_id_fkey
    FOREIGN KEY (tenant_id, incident_id) REFERENCES incidents(tenant_id, id);

ALTER TABLE memory_conflicts ADD CONSTRAINT memory_conflicts_tenant_id_first_memory_id_fkey
    FOREIGN KEY (tenant_id, first_memory_id) REFERENCES agent_memories(tenant_id, id);

ALTER TABLE memory_conflicts ADD CONSTRAINT memory_conflicts_tenant_id_second_memory_id_fkey
    FOREIGN KEY (tenant_id, second_memory_id) REFERENCES agent_memories(tenant_id, id);

ALTER TABLE memory_embeddings ADD CONSTRAINT memory_embeddings_tenant_id_memory_id_fkey
    FOREIGN KEY (tenant_id, memory_id) REFERENCES agent_memories(tenant_id, id);

ALTER TABLE memory_shards ADD CONSTRAINT memory_shards_tenant_id_memory_id_fkey
    FOREIGN KEY (tenant_id, memory_id) REFERENCES agent_memories(tenant_id, id) ON DELETE CASCADE;

ALTER TABLE memory_verifications ADD CONSTRAINT memory_verifications_tenant_id_memory_id_fkey
    FOREIGN KEY (tenant_id, memory_id) REFERENCES agent_memories(tenant_id, id);

ALTER TABLE model_request_attempts ADD CONSTRAINT model_request_attempts_tenant_id_model_request_id_fkey
    FOREIGN KEY (tenant_id, model_request_id) REFERENCES model_requests(tenant_id, id);

ALTER TABLE model_requests ADD CONSTRAINT model_requests_tenant_id_context_snapshot_id_fkey
    FOREIGN KEY (tenant_id, context_snapshot_id) REFERENCES context_snapshots(tenant_id, id);

ALTER TABLE model_requests ADD CONSTRAINT model_requests_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE model_requests ADD CONSTRAINT model_requests_tenant_id_step_id_fkey
    FOREIGN KEY (tenant_id, step_id) REFERENCES agent_steps(tenant_id, id);

ALTER TABLE model_stream_segments ADD CONSTRAINT model_stream_segments_tenant_id_model_request_id_fkey
    FOREIGN KEY (tenant_id, model_request_id) REFERENCES model_requests(tenant_id, id);

ALTER TABLE model_usage_ledger ADD CONSTRAINT model_usage_ledger_supersedes_id_fkey
    FOREIGN KEY (supersedes_id) REFERENCES model_usage_ledger(id);

ALTER TABLE model_usage_ledger ADD CONSTRAINT model_usage_ledger_tenant_id_model_attempt_id_fkey
    FOREIGN KEY (tenant_id, model_attempt_id) REFERENCES model_request_attempts(tenant_id, id);

ALTER TABLE observability_queries ADD CONSTRAINT observability_queries_tenant_id_source_id_fkey
    FOREIGN KEY (tenant_id, source_id) REFERENCES observability_sources(tenant_id, id);

ALTER TABLE observability_source_revisions ADD CONSTRAINT observability_source_revisions_tenant_id_source_id_fkey
    FOREIGN KEY (tenant_id, source_id) REFERENCES observability_sources(tenant_id, id);

ALTER TABLE profile_channels ADD CONSTRAINT profile_channels_tenant_id_profile_id_active_version_fkey
    FOREIGN KEY (tenant_id, profile_id, active_version) REFERENCES agent_profiles(tenant_id, profile_id, version);

ALTER TABLE run_checkpoints ADD CONSTRAINT run_checkpoints_tenant_id_context_snapshot_id_fkey
    FOREIGN KEY (tenant_id, context_snapshot_id) REFERENCES context_snapshots(tenant_id, id);

ALTER TABLE run_checkpoints ADD CONSTRAINT run_checkpoints_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE run_commands ADD CONSTRAINT run_commands_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE run_events ADD CONSTRAINT run_events_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE run_feedback ADD CONSTRAINT run_feedback_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE run_thoughts ADD CONSTRAINT run_thoughts_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id) ON DELETE CASCADE;

ALTER TABLE run_thoughts ADD CONSTRAINT run_thoughts_tenant_id_step_id_fkey
    FOREIGN KEY (tenant_id, step_id) REFERENCES agent_steps(tenant_id, id) ON DELETE CASCADE;

ALTER TABLE step_attempts ADD CONSTRAINT step_attempts_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id);

ALTER TABLE step_attempts ADD CONSTRAINT step_attempts_tenant_id_step_id_fkey
    FOREIGN KEY (tenant_id, step_id) REFERENCES agent_steps(tenant_id, id);

ALTER TABLE step_capability_refs ADD CONSTRAINT step_capability_refs_tenant_id_run_id_fkey
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs(tenant_id, id) ON DELETE CASCADE;

ALTER TABLE step_capability_refs ADD CONSTRAINT step_capability_refs_tenant_id_step_id_fkey
    FOREIGN KEY (tenant_id, step_id) REFERENCES agent_steps(tenant_id, id) ON DELETE CASCADE;

ALTER TABLE step_memory_hits ADD CONSTRAINT step_memory_hits_tenant_id_memory_id_fkey
    FOREIGN KEY (tenant_id, memory_id) REFERENCES agent_memories(tenant_id, id);

ALTER TABLE step_memory_hits ADD CONSTRAINT step_memory_hits_tenant_id_step_id_fkey
    FOREIGN KEY (tenant_id, step_id) REFERENCES agent_steps(tenant_id, id);

ALTER TABLE step_output_revisions ADD CONSTRAINT step_output_revisions_tenant_id_command_id_fkey
    FOREIGN KEY (tenant_id, command_id) REFERENCES run_commands(tenant_id, id);

ALTER TABLE step_output_revisions ADD CONSTRAINT step_output_revisions_tenant_id_step_id_fkey
    FOREIGN KEY (tenant_id, step_id) REFERENCES agent_steps(tenant_id, id);

ALTER TABLE thought_refs ADD CONSTRAINT thought_refs_tenant_id_thought_id_fkey
    FOREIGN KEY (tenant_id, thought_id) REFERENCES run_thoughts(tenant_id, id) ON DELETE CASCADE;

ALTER TABLE watch_firings ADD CONSTRAINT watch_firings_tenant_id_watch_id_fkey
    FOREIGN KEY (tenant_id, watch_id) REFERENCES work_watches(tenant_id, id);

ALTER TABLE work_actions ADD CONSTRAINT work_actions_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_commands ADD CONSTRAINT work_commands_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_correlations ADD CONSTRAINT work_correlations_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_dependencies ADD CONSTRAINT work_dependencies_tenant_id_child_work_id_fkey
    FOREIGN KEY (tenant_id, child_work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_dependencies ADD CONSTRAINT work_dependencies_tenant_id_parent_work_id_fkey
    FOREIGN KEY (tenant_id, parent_work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_events ADD CONSTRAINT work_events_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_evidence ADD CONSTRAINT work_evidence_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_findings ADD CONSTRAINT work_findings_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_goals ADD CONSTRAINT work_goals_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_hypotheses ADD CONSTRAINT work_hypotheses_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_outbox_messages ADD CONSTRAINT work_outbox_messages_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_outcomes ADD CONSTRAINT work_outcomes_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_run_links ADD CONSTRAINT work_run_links_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_subject_links ADD CONSTRAINT work_subject_links_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

ALTER TABLE work_watches ADD CONSTRAINT work_watches_tenant_id_work_id_fkey
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works(tenant_id, id);

CREATE INDEX idx_action_intents_rate ON action_intents (tenant_id, tool_name, created_at);

CREATE INDEX active_action_holds ON admission_reservations (tenant_id, owner, work_id, work_generation)
    WHERE ((status = 'ACTIVE'::text) AND (resource = ANY (ARRAY['gpu_devices'::text, 'hourly_usd_micros'::text, 'failover_rps'::text])));
CREATE INDEX idx_reservations_reap ON admission_reservations (expires_at)
    WHERE (status = 'ACTIVE'::text);
CREATE INDEX idx_reservations_work ON admission_reservations (tenant_id, work_id)
    WHERE (status = 'ACTIVE'::text);

CREATE INDEX idx_memories_history ON agent_memories (tenant_id, updated_at DESC, id DESC);
CREATE INDEX idx_memory_personal ON agent_memories (tenant_id, scope_id, updated_at DESC)
    WHERE ((scope = 'user'::text) AND (status = 'ACTIVE'::text));
CREATE INDEX idx_memory_playbooks ON agent_memories (tenant_id, status)
    WHERE ((applicability ->> 'kind'::text) = 'playbook'::text);
CREATE INDEX idx_memory_scope ON agent_memories (tenant_id, scope, scope_id, memory_type, status);
CREATE INDEX idx_memory_subject ON agent_memories (tenant_id, subject)
    WHERE (status = ANY (ARRAY['VERIFIED'::text, 'APPROVED'::text, 'CANDIDATE'::text, 'CONTESTED'::text, 'STALE'::text]));
CREATE INDEX idx_memory_terms_pending ON agent_memories (updated_at)
    WHERE (search_terms_v = 0);
CREATE INDEX idx_memory_tsv ON agent_memories USING gin (search_tsv);
CREATE UNIQUE INDEX uq_memory_content ON agent_memories (tenant_id, scope, scope_id, content_hash)
    WHERE (status <> ALL (ARRAY['REVOKED'::text, 'SUPERSEDED'::text]));

CREATE INDEX idx_memory_acl_subject ON agent_memory_acl (tenant_id, subject_type, subject_id, memory_id);

CREATE INDEX agent_runs_work_reservations ON agent_runs (id)
    WHERE ((work_owner IS NOT NULL) AND (status <> ALL (ARRAY['COMPLETED'::text, 'FAILED'::text, 'CANCELLED'::text])));
CREATE INDEX idx_agent_runs_session ON agent_runs (tenant_id, session_id, created_at DESC)
    WHERE (session_id IS NOT NULL);
CREATE INDEX idx_agent_runs_tenant_created ON agent_runs (tenant_id, created_at DESC, id DESC);
CREATE INDEX idx_agent_runs_tenant_status ON agent_runs (tenant_id, status);
CREATE INDEX idx_run_incident ON agent_runs (tenant_id, incident_id, created_at DESC);
CREATE INDEX idx_run_lease ON agent_runs (lease_until)
    WHERE (status = 'RUNNING'::text);
CREATE INDEX idx_run_parent ON agent_runs (tenant_id, parent_run_id)
    WHERE (parent_run_id IS NOT NULL);
CREATE INDEX idx_run_queue ON agent_runs (not_before NULLS FIRST, created_at, id)
    WHERE ((status = 'QUEUED'::text) AND (desired_state = 'RUNNING'::text));
CREATE INDEX idx_run_tenant_live ON agent_runs (tenant_id, status, lease_until)
    WHERE (status <> ALL (ARRAY['COMPLETED'::text, 'FAILED'::text, 'CANCELLED'::text]));

CREATE INDEX agent_works_improvement_due ON agent_works (improvement_due_at, tenant_id, id)
    WHERE ((improvement_due_at IS NOT NULL) AND (status <> ALL (ARRAY['SUCCEEDED'::text, 'FAILED'::text, 'CANCELLED'::text])));
CREATE INDEX agent_works_source ON agent_works (tenant_id, (((goal -> 'labels'::text) ->> 'source_work'::text)), created_at DESC, id DESC)
    WHERE (((goal -> 'labels'::text) ->> 'source_work'::text) IS NOT NULL);
CREATE INDEX idx_agent_works_parent ON agent_works (tenant_id, parent_work_id)
    WHERE (parent_work_id IS NOT NULL);
CREATE INDEX idx_agent_works_queue ON agent_works (tenant_id, status, priority DESC, created_at);
CREATE INDEX idx_agent_works_queue_wake ON agent_works (queue, wake_at)
    WHERE (wake_at IS NOT NULL);
CREATE INDEX idx_agent_works_recent ON agent_works (tenant_id, updated_at DESC, id DESC);
CREATE INDEX idx_agent_works_root ON agent_works (tenant_id, root_work_id)
    WHERE (root_work_id IS NOT NULL);
CREATE INDEX idx_agent_works_wake ON agent_works (wake_at)
    WHERE (wake_at IS NOT NULL);

CREATE UNIQUE INDEX idx_alert_episode_open ON alert_episodes (tenant_id, fingerprint)
    WHERE (state = 'FIRING'::text);
CREATE INDEX idx_alert_episode_resolution ON alert_episodes (tenant_id, alert_name, subject_ref, state, last_event_at DESC);
CREATE INDEX idx_alert_episode_symptom ON alert_episodes (tenant_id, symptom_id, state);

CREATE INDEX idx_alert_instances_episode ON alert_instances (tenant_id, episode_id, occurred_at DESC);
CREATE INDEX idx_alert_instances_subject ON alert_instances (tenant_id, subject_ref, occurred_at DESC);

CREATE INDEX idx_alert_symptoms_subject ON alert_symptoms (tenant_id, subject_ref, state, window_end DESC);

CREATE INDEX idx_approval_expiry ON approval_requests (expires_at)
    WHERE (status = 'PENDING'::text);
CREATE UNIQUE INDEX uq_pending_approval_per_intent ON approval_requests (action_intent_id)
    WHERE (status = 'PENDING'::text);

CREATE INDEX idx_artifact_cleanup ON artifact_objects (status, next_attempt_at, lease_expires_at);

CREATE INDEX idx_artifact_reference_target ON artifact_references (tenant_id, referrer_type, referrer_id);

CREATE INDEX idx_capability_nodes_kind ON capability_nodes (tenant_id, kind, name);
CREATE INDEX idx_capability_nodes_service ON capability_nodes (tenant_id, service_id)
    WHERE (service_id <> ''::text);

CREATE INDEX idx_capability_relations_dst ON capability_relations (tenant_id, dst_ref);
CREATE INDEX idx_capability_relations_src ON capability_relations (tenant_id, src_ref);

CREATE INDEX capacity_waiters_expiry ON capacity_waiters (expires_at);

CREATE INDEX idx_change_records_time ON change_records (tenant_id, started_at DESC);

CREATE INDEX idx_change_subjects_ref ON change_subjects (tenant_id, subject_ref, started_at DESC);

CREATE INDEX idx_turns_history ON conversation_turns (tenant_id, session_id, branch_id, seq);
CREATE INDEX idx_turns_queued ON conversation_turns (tenant_id, branch_id, seq)
    WHERE (status = 'QUEUED'::text);
CREATE INDEX idx_turns_session_created ON conversation_turns (tenant_id, session_id, created_at DESC);

CREATE INDEX idx_event_decisions_work ON event_correlation_decisions (tenant_id, work_id, created_at DESC);

CREATE INDEX idx_event_inbox_pending ON event_inbox (received_at)
    WHERE (processing_state = ANY (ARRAY['NEW'::text, 'FAILED'::text]));
CREATE INDEX idx_event_inbox_retention ON event_inbox (received_at)
    WHERE (processing_state = ANY (ARRAY['PROCESSED'::text, 'IGNORED'::text, 'DEAD'::text]));
CREATE INDEX idx_event_inbox_source_type_time ON event_inbox (tenant_id, source, event_type, occurred_at);
CREATE INDEX idx_event_inbox_subject_time ON event_inbox (tenant_id, subject_ref, occurred_at DESC);
CREATE INDEX idx_event_inbox_type_time ON event_inbox (tenant_id, event_type, occurred_at DESC);
CREATE INDEX idx_event_inbox_work ON event_inbox (tenant_id, work_id)
    WHERE (work_id IS NOT NULL);

CREATE UNIQUE INDEX uq_active_rollout ON evolution_rollouts (tenant_id, profile_id)
    WHERE (status = ANY (ARRAY['PENDING_APPROVAL'::text, 'CANARY'::text]));

CREATE INDEX idx_experiences_history ON experiences (tenant_id, created_at DESC, id DESC);

CREATE INDEX idx_external_tool_effects_open ON external_tool_effects (tenant_id, target)
    WHERE (state = ANY (ARRAY['PREPARED'::text, 'DISPATCHED'::text, 'UNKNOWN'::text]));

CREATE INDEX idx_flow_node_runs_flow ON flow_node_runs (tenant_id, flow_run_id, status);

CREATE INDEX idx_flow_runs_status ON flow_runs (tenant_id, status);

CREATE INDEX idx_memory_shards_key ON memory_shards (tenant_id, shard_key, memory_id);
CREATE INDEX idx_memory_shards_memory ON memory_shards (tenant_id, memory_id);

CREATE INDEX idx_run_thoughts_kind ON run_thoughts (tenant_id, kind, created_at DESC);
CREATE INDEX idx_run_thoughts_run ON run_thoughts (tenant_id, run_id, step_id, seq);

CREATE INDEX idx_step_capability_refs_cap ON step_capability_refs (tenant_id, capability_ref, created_at DESC);
CREATE INDEX idx_step_capability_refs_run ON step_capability_refs (tenant_id, run_id);

CREATE INDEX idx_thought_refs_ref ON thought_refs (tenant_id, ref);

CREATE INDEX incident_duties_due ON incident_duties (next_at, tenant_id, work_id)
    WHERE (next_at IS NOT NULL);

CREATE INDEX idx_memory_curation_status ON memory_curation_proposals (tenant_id, status, created_at DESC);

CREATE INDEX idx_memory_outcomes_work ON memory_outcomes (tenant_id, work_id);

CREATE INDEX idx_memory_verification_version ON memory_verifications (tenant_id, memory_id, memory_version DESC);

CREATE INDEX idx_model_requests_run ON model_requests (tenant_id, run_id, created_at DESC);

CREATE INDEX idx_stream_segments_expiry ON model_stream_segments (expires_at);
CREATE INDEX idx_stream_segments_run ON model_stream_segments (tenant_id, run_id, created_at);

CREATE INDEX idx_usage_tenant_time ON model_usage_ledger (tenant_id, recorded_at DESC);

CREATE INDEX idx_observability_queries_source ON observability_queries (tenant_id, source_id, created_at DESC);
CREATE INDEX idx_observability_queries_work ON observability_queries (tenant_id, work_id, created_at DESC);

CREATE INDEX idx_outbox_aggregate ON outbox_messages (aggregate_id)
    WHERE (published_at IS NULL);
CREATE INDEX idx_outbox_pending ON outbox_messages (next_retry_at, created_at)
    WHERE (published_at IS NULL);

CREATE INDEX idx_reasoning_scores_memories ON reasoning_scores USING gin (memory_ids);
CREATE INDEX idx_reasoning_scores_profile ON reasoning_scores (tenant_id, profile_id, profile_version, scored_at DESC);

CREATE INDEX idx_events_log ON run_events (tx_id, global_seq);
CREATE INDEX idx_events_tenant_time ON run_events (tenant_id, committed_at DESC);

CREATE INDEX idx_audit_tenant_time ON security_audit_log (tenant_id, occurred_at DESC);

CREATE INDEX idx_security_decision_request ON security_decision_audit (tenant_id, request_id, created_at DESC);

CREATE INDEX idx_security_revocation_event_scope ON security_revocation_event (tenant_id, scope_type, scope_id, scope_version DESC);

CREATE INDEX idx_trigger_dedup_expiry ON trigger_dedup (expires_at);

CREATE INDEX idx_guarded_compensation_unsettled ON work_actions (id)
    WHERE compensation_requires_scheduler(state, record);
CREATE INDEX idx_work_actions_dispatched ON work_actions (dispatched_at)
    WHERE (state = 'DISPATCHED'::text);
CREATE INDEX idx_work_actions_open_lock_ref ON work_actions (tenant_id, ((record ->> 'lock_ref'::text)))
    WHERE (state = ANY (ARRAY['DISPATCHED'::text, 'EFFECT_UNKNOWN'::text, 'MANUAL_RECOVERY'::text, 'APPLIED'::text, 'VERIFYING'::text]));
CREATE INDEX idx_work_actions_open_target_uid ON work_actions (tenant_id, ((record ->> 'target_uid'::text)))
    WHERE (state = ANY (ARRAY['DISPATCHED'::text, 'EFFECT_UNKNOWN'::text, 'MANUAL_RECOVERY'::text, 'APPLIED'::text, 'VERIFYING'::text]));
CREATE INDEX idx_work_actions_rate_history ON work_actions (tenant_id, action_name, created_at)
    WHERE (state <> 'REJECTED'::text);
CREATE INDEX idx_work_actions_recovery ON work_actions (updated_at, tenant_id, id)
    WHERE (state = ANY (ARRAY['DISPATCHED'::text, 'EFFECT_UNKNOWN'::text, 'APPLIED'::text, 'VERIFYING'::text]));
CREATE INDEX idx_work_actions_review ON work_actions (tenant_id, id)
    WHERE (state = 'WAITING_APPROVAL'::text);
CREATE INDEX idx_work_actions_state ON work_actions (tenant_id, state, updated_at);
CREATE INDEX idx_work_actions_work ON work_actions (tenant_id, work_id, created_at);

CREATE INDEX idx_work_run_links_active ON work_run_links (tenant_id, work_id)
    WHERE (role = 'owner'::text);
CREATE UNIQUE INDEX uq_work_run_single_owner ON work_run_links (tenant_id, run_id)
    WHERE (role = 'owner'::text);

CREATE INDEX idx_work_correlations_expiry ON work_correlations (expires_at);

CREATE INDEX idx_work_dependencies_child ON work_dependencies (tenant_id, child_work_id);

CREATE INDEX idx_work_events_correlation ON work_events (tenant_id, correlation_key, work_id, event_seq);

CREATE INDEX idx_work_evidence_work ON work_evidence (tenant_id, work_id, captured_at);

CREATE INDEX idx_work_findings_work ON work_findings (tenant_id, work_id, created_at);

CREATE INDEX idx_work_outbox_due ON work_outbox_messages (next_retry_at, created_at)
    WHERE (published_at IS NULL);

CREATE INDEX idx_work_outcomes_recent ON work_outcomes (tenant_id, work_id, evaluated_at DESC);

CREATE INDEX idx_work_revocations_pending ON work_revocations (next_attempt_at, created_at)
    WHERE (completed_at IS NULL);
CREATE INDEX idx_work_revocations_source ON work_revocations (tenant_id, source_work_id, source_generation)
    WHERE (completed_at IS NULL);

CREATE INDEX idx_work_subject_lookup ON work_subject_links (tenant_id, subject_kind, subject_id);

CREATE INDEX idx_watches_due ON work_watches (next_check_at)
    WHERE ((status = 'ACTIVE'::text) AND (next_check_at IS NOT NULL));
CREATE INDEX idx_watches_event ON work_watches (tenant_id, mode)
    WHERE (status = 'ACTIVE'::text);
CREATE INDEX idx_watches_work ON work_watches (tenant_id, work_id, status);

CREATE INDEX idx_world_entities_attrs ON world_entities USING gin (attributes jsonb_path_ops);

CREATE INDEX idx_world_facts_series ON world_facts (tenant_id, subject_ref, predicate, source, valid_from);
CREATE INDEX idx_world_facts_subject ON world_facts (tenant_id, subject_ref, predicate, valid_from DESC);

CREATE INDEX idx_world_relations_dst ON world_relations (tenant_id, to_ref, valid_from DESC);
CREATE INDEX idx_world_relations_src ON world_relations (tenant_id, from_ref, relation_type, valid_from DESC);

CREATE INDEX idx_world_snapshots_digest ON world_snapshots (tenant_id, digest);

CREATE VIEW graph_edges AS
 SELECT step_capability_refs.tenant_id,
    ('step:'::text || step_capability_refs.step_id) AS src,
    'uses'::text AS relation,
    step_capability_refs.capability_ref AS dst,
    'runtime'::text AS source,
    1.0 AS weight,
    jsonb_build_object('role', step_capability_refs.role) AS attrs
   FROM step_capability_refs
UNION ALL
 SELECT run_thoughts.tenant_id,
    ('step:'::text || run_thoughts.step_id) AS src,
    'produces'::text AS relation,
    ('thought:'::text || run_thoughts.id) AS dst,
    'runtime'::text AS source,
    1.0 AS weight,
    jsonb_build_object('kind', run_thoughts.kind, 'seq', run_thoughts.seq) AS attrs
   FROM run_thoughts
UNION ALL
 SELECT thought_refs.tenant_id,
    ('thought:'::text || thought_refs.thought_id) AS src,
    thought_refs.relation,
    thought_refs.ref AS dst,
    'runtime'::text AS source,
    1.0 AS weight,
    '{}'::jsonb AS attrs
   FROM thought_refs
UNION ALL
 SELECT h.tenant_id,
    ('step:'::text || h.step_id) AS src,
    'cites'::text AS relation,
    ((('memory:'::text || h.memory_id) || '@'::text) || m.current_version) AS dst,
    'runtime'::text AS source,
    1.0 AS weight,
    jsonb_build_object('rank', h.rank, 'score', h.score) AS attrs
   FROM (step_memory_hits h
     JOIN agent_memories m ON (((m.tenant_id = h.tenant_id) AND (m.id = h.memory_id))))
UNION ALL
 SELECT s.tenant_id,
    ((('memory:'::text || s.memory_id) || '@'::text) || m.current_version) AS src,
    'belongs_to'::text AS relation,
    s.shard_key AS dst,
    s.source,
    s.weight,
    '{}'::jsonb AS attrs
   FROM (memory_shards s
     JOIN agent_memories m ON (((m.tenant_id = s.tenant_id) AND (m.id = s.memory_id))))
UNION ALL
 SELECT capability_relations.tenant_id,
    capability_relations.src_ref AS src,
    capability_relations.relation,
    capability_relations.dst_ref AS dst,
    capability_relations.source,
    capability_relations.weight,
    capability_relations.attrs
   FROM capability_relations
UNION ALL
 SELECT capability_nodes.tenant_id,
    capability_nodes.ref AS src,
    'related_to'::text AS relation,
    ('service:'::text || capability_nodes.service_id) AS dst,
    'derived'::text AS source,
    1.0 AS weight,
    '{}'::jsonb AS attrs
   FROM capability_nodes
  WHERE (capability_nodes.service_id <> ''::text)
UNION ALL
 SELECT service_dependencies.tenant_id,
    ('service:'::text || service_dependencies.service_id) AS src,
    'depends_on'::text AS relation,
    ('service:'::text || service_dependencies.depends_on) AS dst,
    'derived'::text AS source,
    1.0 AS weight,
    jsonb_build_object('relation', service_dependencies.relation) AS attrs
   FROM service_dependencies
UNION ALL
 SELECT agent_steps.tenant_id,
    ('step:'::text || agent_steps.id) AS src,
    'belongs_to'::text AS relation,
    ('run:'::text || agent_steps.run_id) AS dst,
    'derived'::text AS source,
    1.0 AS weight,
    '{}'::jsonb AS attrs
   FROM agent_steps
UNION ALL
 SELECT agent_runs.tenant_id,
    ('run:'::text || agent_runs.id) AS src,
    'belongs_to'::text AS relation,
    ('incident:'::text || agent_runs.incident_id) AS dst,
    'derived'::text AS source,
    1.0 AS weight,
    '{}'::jsonb AS attrs
   FROM agent_runs
  WHERE (agent_runs.incident_id IS NOT NULL)
UNION ALL
 SELECT incidents.tenant_id,
    ('incident:'::text || incidents.id) AS src,
    'belongs_to'::text AS relation,
    ('service:'::text || incidents.service_id) AS dst,
    'derived'::text AS source,
    1.0 AS weight,
    '{}'::jsonb AS attrs
   FROM incidents;

CREATE VIEW graph_nodes AS
 SELECT capability_nodes.tenant_id,
    capability_nodes.ref,
    capability_nodes.kind,
    capability_nodes.name AS label,
    jsonb_build_object('version', capability_nodes.version, 'owner', capability_nodes.owner, 'source', capability_nodes.source, 'risk', capability_nodes.risk, 'trust', capability_nodes.trust, 'service_id', capability_nodes.service_id, 'labels', capability_nodes.labels) AS attrs,
    capability_nodes.synced_at AS updated_at
   FROM capability_nodes
UNION ALL
 SELECT agent_memories.tenant_id,
    ((('memory:'::text || agent_memories.id) || '@'::text) || agent_memories.current_version) AS ref,
    'memory'::text AS kind,
    COALESCE(NULLIF(agent_memories.title, ''::text), agent_memories.subject) AS label,
    jsonb_build_object('status', agent_memories.status, 'trust', agent_memories.trust, 'sensitivity', agent_memories.sensitivity, 'scope', agent_memories.scope, 'scope_id', agent_memories.scope_id, 'memory_type', agent_memories.memory_type) AS attrs,
    agent_memories.updated_at
   FROM agent_memories
UNION ALL
 SELECT incidents.tenant_id,
    ('service:'::text || incidents.service_id) AS ref,
    'service'::text AS kind,
    incidents.service_id AS label,
    '{}'::jsonb AS attrs,
    max(incidents.created_at) AS updated_at
   FROM incidents
  GROUP BY incidents.tenant_id, incidents.service_id
UNION ALL
 SELECT incidents.tenant_id,
    ('incident:'::text || incidents.id) AS ref,
    'incident'::text AS kind,
    ((COALESCE(NULLIF(incidents.service_id, ''::text), 'incident'::text) || ' · '::text) || "left"((incidents.id)::text, 8)) AS label,
    jsonb_build_object('status', incidents.status, 'environment', incidents.environment, 'service_id', incidents.service_id) AS attrs,
    incidents.created_at AS updated_at
   FROM incidents
UNION ALL
 SELECT agent_runs.tenant_id,
    ('run:'::text || agent_runs.id) AS ref,
    'run'::text AS kind,
    ('run '::text || "left"((agent_runs.id)::text, 8)) AS label,
    jsonb_build_object('status', agent_runs.status, 'profile_id', agent_runs.profile_id, 'profile_version', agent_runs.profile_version, 'initiator_type', agent_runs.initiator_type, 'initiator_id', agent_runs.initiator_id) AS attrs,
    agent_runs.created_at AS updated_at
   FROM agent_runs
UNION ALL
 SELECT s.tenant_id,
    ('step:'::text || s.id) AS ref,
    'step'::text AS kind,
    ((s.kind || ' #'::text) || s.seq) AS label,
    jsonb_build_object('status', s.status, 'kind', s.kind, 'executor', s.executor_name, 'run_id', s.run_id, 'initiator_type', r.initiator_type, 'initiator_id', r.initiator_id) AS attrs,
    s.updated_at
   FROM (agent_steps s
     JOIN agent_runs r ON (((r.tenant_id = s.tenant_id) AND (r.id = s.run_id))))
UNION ALL
 SELECT t.tenant_id,
    ('thought:'::text || t.id) AS ref,
    'thought'::text AS kind,
    ((t.kind || ': '::text) || "left"(t.summary, 80)) AS label,
    jsonb_build_object('status', t.status, 'confidence', t.confidence, 'step_id', t.step_id, 'structured', t.structured, 'run_id', t.run_id, 'initiator_type', r.initiator_type, 'initiator_id', r.initiator_id) AS attrs,
    t.created_at AS updated_at
   FROM (run_thoughts t
     JOIN agent_runs r ON (((r.tenant_id = t.tenant_id) AND (r.id = t.run_id))))
UNION ALL
 SELECT memory_shards.tenant_id,
    memory_shards.shard_key AS ref,
    'shard'::text AS kind,
    memory_shards.shard_key AS label,
    '{}'::jsonb AS attrs,
    max(memory_shards.created_at) AS updated_at
   FROM memory_shards
  GROUP BY memory_shards.tenant_id, memory_shards.shard_key;

CREATE VIEW model_usage_effective AS
 SELECT DISTINCT ON (model_attempt_id) id,
    tenant_id,
    model_attempt_id,
    usage_state,
    revision,
    supersedes_id,
    input_tokens,
    output_tokens,
    cached_input_tokens,
    cache_write_tokens,
    pricing_version,
    estimated_cost_micros,
    reconciled_cost_micros,
    recorded_at
   FROM model_usage_ledger
  ORDER BY model_attempt_id, revision DESC;

CREATE VIEW work_assignments AS
 SELECT tenant_id,
    work_id,
    run_id,
    generation,
    stage_id,
    COALESCE(agent_role, phase) AS role,
    required,
    status,
    outcome,
    cost_micros,
    evidence_refs,
    created_at,
    finished_at
   FROM work_run_links
  WHERE ((role = 'owner'::text) AND (stage_id IS NOT NULL) AND harness_tenant_visible(tenant_id));

CREATE TRIGGER action_compensation_binding BEFORE INSERT OR UPDATE OF state, record ON work_actions
    FOR EACH ROW EXECUTE FUNCTION protect_action_compensation_binding();

CREATE TRIGGER compensation_scheduler_retirement AFTER INSERT OR UPDATE OF state, record ON work_actions
    FOR EACH ROW EXECUTE FUNCTION fence_compensation_scheduler_retirement();

CREATE TRIGGER event_inbox_coverage_changes AFTER INSERT OR DELETE ON event_inbox
    FOR EACH ROW EXECUTE FUNCTION maintain_event_source_coverage();

CREATE TRIGGER work_actions_run_tenant BEFORE INSERT OR UPDATE OF run_id, tenant_id ON work_actions
    FOR EACH ROW EXECUTE FUNCTION harness_check_run_tenant();

CREATE TRIGGER work_run_links_run_tenant BEFORE INSERT OR UPDATE OF run_id, tenant_id ON work_run_links
    FOR EACH ROW EXECUTE FUNCTION harness_check_run_tenant();

DO $$
DECLARE
  relation text;
BEGIN
  FOREACH relation IN ARRAY ARRAY[
    'action_intents', 'action_target_locks', 'admission_budgets', 'admission_reservations',
    'agent_kv', 'agent_memories', 'agent_memory_acl', 'agent_memory_versions',
    'agent_runs', 'agent_steps', 'agent_works', 'alert_episodes',
    'alert_instances', 'alert_symptoms', 'approval_requests', 'artifact_holds',
    'artifact_objects', 'artifact_references', 'artifact_retention_policies', 'capability_nodes',
    'capability_relations', 'change_records', 'change_subjects', 'cognitive_artifacts',
    'context_snapshots', 'conversation_branches', 'conversation_messages', 'conversation_sessions',
    'conversation_turns', 'evaluation_runs', 'event_correlation_decisions', 'event_inbox',
    'event_source_coverage', 'evolution_candidates', 'evolution_rollouts', 'experiences',
    'flow_inputs', 'flow_node_runs', 'flow_runs', 'incident_duties',
    'incident_memory_events', 'memory_conflicts', 'memory_curation_proposals', 'memory_outcomes',
    'memory_shards', 'memory_verifications', 'model_request_attempts', 'model_requests',
    'model_usage_ledger', 'observability_queries', 'observability_source_revisions', 'observability_sources',
    'reasoning_scores', 'run_checkpoints', 'run_commands', 'run_events',
    'run_thoughts', 'runbooks', 'security_audit_log', 'security_decision_audit',
    'security_revocation_event', 'security_revocation_request', 'security_revocation_scope', 'service_windows',
    'source_reconcile_checkpoints', 'step_attempts', 'step_capability_refs', 'step_output_revisions',
    'tenant_extensions', 'tenant_tool_settings', 'thought_refs', 'trigger_dedup',
    'watch_firings', 'work_actions', 'work_commands', 'work_correlations',
    'work_dependencies', 'work_events', 'work_evidence', 'work_findings',
    'work_goals', 'work_hypotheses', 'work_outbox_messages', 'work_outcomes',
    'work_revocations', 'work_run_links', 'work_subject_links', 'work_watches',
    'world_collector_health', 'world_entities', 'world_facts', 'world_relations',
    'world_snapshots'
  ] LOOP
    EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', relation);
    EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', relation);
    EXECUTE format('CREATE POLICY %I ON %I USING (harness_tenant_visible(tenant_id))
                    WITH CHECK (harness_tenant_visible(tenant_id))',
                    CASE WHEN relation = 'memory_outcomes' THEN 'memory_outcomes_tenant' ELSE 'tenant_isolation' END,
                    relation);
  END LOOP;
END $$;
