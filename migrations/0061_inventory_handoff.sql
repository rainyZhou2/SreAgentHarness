ALTER TABLE inventory_owners ADD COLUMN candidate_id text NOT NULL DEFAULT '';
ALTER TABLE inventory_owners ADD COLUMN candidate_epoch bigint NOT NULL DEFAULT 0 CHECK (candidate_epoch >= 0);
ALTER TABLE inventory_owners ADD COLUMN candidate_until timestamptz;
ALTER TABLE inventory_owners ADD COLUMN load_units integer NOT NULL DEFAULT 1 CHECK (load_units BETWEEN 1 AND 2048);
ALTER TABLE inventory_snapshots ADD COLUMN nodes_at timestamptz;
ALTER TABLE inventory_snapshots ADD COLUMN pods_at timestamptz;

CREATE TABLE inventory_collectors (
    owner_id text NOT NULL CHECK (owner_id <> ''),
    cluster_uid text NOT NULL CHECK (cluster_uid <> ''),
    capacity integer NOT NULL CHECK (capacity BETWEEN 1 AND 10000),
    valid_until timestamptz NOT NULL,
    PRIMARY KEY (owner_id, cluster_uid)
);
REVOKE ALL ON inventory_collectors FROM PUBLIC;
