CREATE TABLE model_budget_day (
    tenant_id text NOT NULL,
    bill_day date NOT NULL,
    policy_rev text NOT NULL,
    limit_micros bigint NOT NULL CHECK (limit_micros >= 0),
    opening_micros bigint NOT NULL DEFAULT 0 CHECK (opening_micros >= 0),
    spent_micros bigint NOT NULL DEFAULT 0 CHECK (spent_micros >= 0),
    held_micros bigint NOT NULL DEFAULT 0 CHECK (held_micros >= 0),
    frozen boolean NOT NULL DEFAULT false,
    PRIMARY KEY (tenant_id, bill_day)
);

CREATE TABLE model_budget_run (
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    policy_rev text NOT NULL,
    limit_micros bigint NOT NULL CHECK (limit_micros >= 0),
    opening_micros bigint NOT NULL DEFAULT 0 CHECK (opening_micros >= 0),
    spent_micros bigint NOT NULL DEFAULT 0 CHECK (spent_micros >= 0),
    held_micros bigint NOT NULL DEFAULT 0 CHECK (held_micros >= 0),
    frozen boolean NOT NULL DEFAULT false,
    PRIMARY KEY (tenant_id, run_id),
    FOREIGN KEY (tenant_id, run_id) REFERENCES agent_runs (tenant_id, id)
);

CREATE TABLE model_budget_hold (
    tenant_id text NOT NULL,
    attempt_id uuid NOT NULL,
    run_id uuid NOT NULL,
    bill_day date NOT NULL,
    logical_key text NOT NULL,
    attempt_no integer NOT NULL CHECK (attempt_no > 0),
    request_digest text NOT NULL,
    price_rev text NOT NULL,
    upper_micros bigint NOT NULL CHECK (upper_micros >= 0),
    actual_micros bigint CHECK (actual_micros >= 0),
    state text NOT NULL CHECK (state IN ('HELD','SENDING','UNKNOWN','RELEASED','SETTLED')),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    usage_revision integer NOT NULL DEFAULT 1 CHECK (usage_revision > 0),
    receipt_digest text,
    reconcile_owner text NOT NULL,
    next_check_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, attempt_id),
    UNIQUE (tenant_id, logical_key, attempt_no),
    FOREIGN KEY (tenant_id, attempt_id) REFERENCES model_request_attempts (tenant_id, id),
    FOREIGN KEY (tenant_id, bill_day) REFERENCES model_budget_day (tenant_id, bill_day),
    FOREIGN KEY (tenant_id, run_id) REFERENCES model_budget_run (tenant_id, run_id),
    CHECK ((state = 'SETTLED') = (actual_micros IS NOT NULL)),
    CHECK ((state IN ('HELD','SENDING','UNKNOWN')) = (next_check_at IS NOT NULL))
);

CREATE INDEX idx_model_budget_reconcile ON model_budget_hold (tenant_id, next_check_at)
    WHERE state IN ('HELD','SENDING','UNKNOWN');
CREATE INDEX idx_model_budget_pending_day ON model_budget_day (tenant_id, bill_day)
    WHERE held_micros > 0 OR frozen;
CREATE INDEX idx_model_attempts_tenant_started ON model_request_attempts (tenant_id, started_at);

DO $$
DECLARE
    relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY['model_budget_day','model_budget_run','model_budget_hold'] LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', relation);
        EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', relation);
        EXECUTE format('CREATE POLICY tenant_isolation ON %I USING (harness_tenant_visible(tenant_id))
                        WITH CHECK (harness_tenant_visible(tenant_id))', relation);
    END LOOP;
END $$;
