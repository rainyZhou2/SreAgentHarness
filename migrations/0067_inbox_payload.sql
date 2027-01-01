SET LOCAL lock_timeout = '3s';

ALTER TABLE event_inbox
    ADD COLUMN payload_snappy bytea,
    ADD CONSTRAINT event_inbox_payload_storage CHECK (
        payload_snappy IS NULL OR (
            octet_length(payload_snappy) BETWEEN 1 AND 1048576
            AND payload_hash IS NOT NULL AND payload_ref IS NULL
            AND payload_purged_at IS NULL AND NOT (envelope ? 'payload')
        )
    ) NOT VALID;
