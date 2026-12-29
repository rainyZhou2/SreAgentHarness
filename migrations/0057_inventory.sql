CREATE TABLE inventory_owners (
    cluster_uid text PRIMARY KEY CHECK (cluster_uid <> ''),
    owner_id text NOT NULL CHECK (owner_id <> ''),
    epoch bigint NOT NULL CHECK (epoch > 0),
    lease_until timestamptz NOT NULL
);

CREATE TABLE inventory_snapshots (
    cluster_uid text PRIMARY KEY REFERENCES inventory_owners(cluster_uid),
    owner_epoch bigint NOT NULL CHECK (owner_epoch > 0),
    as_of timestamptz NOT NULL,
    digest text NOT NULL,
    payload text NOT NULL CHECK (octet_length(payload) <= 16777216)
);

CREATE TABLE capacity_bindings (
    device_key text NOT NULL REFERENCES shared_capacity(device_key),
    claim_key text NOT NULL,
    node_key text NOT NULL,
    pod_key text NOT NULL,
    instance_key text NOT NULL,
    parent_key text NOT NULL,
    layout_key text NOT NULL,
    target_key text NOT NULL,
    observed_at timestamptz NOT NULL,
    PRIMARY KEY (device_key, claim_key, instance_key)
);

REVOKE ALL ON inventory_owners, inventory_snapshots, capacity_bindings FROM PUBLIC;
