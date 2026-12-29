CREATE TABLE model_provider_limits (
    provider_id text PRIMARY KEY CHECK (length(provider_id) BETWEEN 1 AND 256),
    rpm bigint NOT NULL CHECK (rpm BETWEEN 1 AND 1000000000),
    tpm bigint NOT NULL CHECK (tpm BETWEEN 1 AND 1000000000000000),
    critical_rpm bigint NOT NULL DEFAULT 0 CHECK (critical_rpm BETWEEN 0 AND rpm),
    critical_tpm bigint NOT NULL DEFAULT 0 CHECK (critical_tpm BETWEEN 0 AND tpm),
    last_admission timestamptz
);

CREATE TABLE model_provider_seconds (
    provider_id text NOT NULL REFERENCES model_provider_limits(provider_id) ON DELETE CASCADE,
    epoch_second bigint NOT NULL CHECK (epoch_second >= 0),
    slot smallint GENERATED ALWAYS AS ((epoch_second % 61)::smallint) STORED,
    requests bigint NOT NULL CHECK (requests BETWEEN 1 AND 1000000000),
    tokens bigint NOT NULL CHECK (tokens BETWEEN 1 AND 1000000000000000),
    normal_requests bigint NOT NULL CHECK (normal_requests BETWEEN 0 AND requests),
    normal_tokens bigint NOT NULL CHECK (normal_tokens BETWEEN 0 AND tokens),
    PRIMARY KEY (provider_id, slot)
);

REVOKE ALL ON model_provider_limits, model_provider_seconds FROM PUBLIC;
