package cpsql

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"go-sre-harness/internal/inventory"
	"go-sre-harness/internal/quota"
)

const sqliteInventorySchema = `CREATE TABLE inventory_owners (
    cluster_uid text PRIMARY KEY CHECK (cluster_uid <> ''),
    owner_id text NOT NULL CHECK (owner_id <> ''),
    epoch INTEGER NOT NULL CHECK (epoch > 0),
    lease_until INTEGER NOT NULL
);

CREATE TABLE inventory_snapshots (
    cluster_uid text PRIMARY KEY REFERENCES inventory_owners(cluster_uid),
    owner_epoch INTEGER NOT NULL CHECK (owner_epoch > 0),
    as_of INTEGER NOT NULL,
    digest text NOT NULL,
    payload text NOT NULL CHECK (length(CAST(payload AS BLOB)) <= 16777216)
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
    observed_at INTEGER NOT NULL,
    PRIMARY KEY (device_key, claim_key, instance_key)
);`

type inventoryStore struct{ db *Store }

func (s *Store) Inventory() inventory.Store { return inventoryStore{s} }

func (s *Store) inventoryNow(ctx context.Context, tx *sql.Tx) (time.Time, error) {
	if s.d == SQLite {
		return s.now().UTC(), nil
	}
	var now time.Time
	err := tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now)
	return now.UTC(), err
}

func (db inventoryStore) Acquire(ctx context.Context, cluster, owner string) (inventory.Lease, error) {
	if !inventory.ValidClusterUID(cluster) || owner == "" || len(owner) > 256 {
		return inventory.Lease{}, inventory.ErrScope
	}
	s := db.db
	out := inventory.Lease{ClusterUID: cluster, Owner: owner}
	err := s.tx(ctx, func(tx *sql.Tx) error {
		insert, err := tx.ExecContext(ctx, s.q("INSERT INTO inventory_owners(cluster_uid,owner_id,epoch,lease_until) VALUES(?,?,1,?) ON CONFLICT(cluster_uid) DO NOTHING"), cluster, owner, s.t(time.Unix(0, 0)))
		if err != nil {
			return err
		}
		added, err := insert.RowsAffected()
		if err != nil {
			return err
		}
		shard, err := s.lockShard(ctx, tx, cluster)
		if err != nil {
			return err
		}
		now, err := s.inventoryNow(ctx, tx)
		if err != nil {
			return err
		}
		if shard.Until.After(now) {
			if shard.Active.Owner != owner {
				return inventory.ErrFenced
			}
		} else if added == 0 {
			if shard.Holds(shard.Candidate, now) {
				return inventory.ErrFenced
			}
			shard.Active.Epoch = max(shard.Active.Epoch, shard.Candidate.Epoch) + 1
			shard.AbortCandidate()
		}
		shard.Active.Owner = owner
		shard.Until = now.Add(inventory.LeaseTTL)
		out = shard.Active
		err = s.saveShard(ctx, tx, shard)
		return err
	})
	if err != nil {
		return inventory.Lease{}, err
	}
	return out, nil
}

func hashInventory(b []byte) string {
	digest := sha256.Sum256(b)
	return hex.EncodeToString(digest[:])
}

func (db inventoryStore) Publish(ctx context.Context, l inventory.Lease, v inventory.View) error {
	if l.Owner == "" {
		return inventory.ErrFenced
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(raw) > 16<<20 || v.LoadUnits < 0 || v.LoadUnits > inventory.MaxLoad {
		return inventory.ErrIncomplete
	}
	sum := hashInventory(raw)
	s := db.db
	return s.tx(ctx, func(tx *sql.Tx) error {
		shard, now, err := s.publishingShard(ctx, tx, l)
		if err != nil {
			return err
		}
		if err := v.Validate(now); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, s.q(`INSERT INTO inventory_snapshots(cluster_uid,owner_epoch,as_of,digest,payload,nodes_at,pods_at) VALUES(?,?,?,?,?,?,?)
          ON CONFLICT(cluster_uid) DO UPDATE SET owner_epoch=excluded.owner_epoch,as_of=excluded.as_of,digest=excluded.digest,payload=excluded.payload,
          nodes_at=excluded.nodes_at,pods_at=excluded.pods_at
          WHERE (inventory_snapshots.nodes_at IS NULL OR inventory_snapshots.nodes_at<=excluded.nodes_at)
            AND (inventory_snapshots.pods_at IS NULL OR inventory_snapshots.pods_at<=excluded.pods_at)
            AND (inventory_snapshots.owner_epoch<excluded.owner_epoch OR inventory_snapshots.nodes_at<excluded.nodes_at
              OR inventory_snapshots.pods_at<excluded.pods_at OR inventory_snapshots.digest=excluded.digest
              OR inventory_snapshots.nodes_at IS NULL OR inventory_snapshots.pods_at IS NULL)`),
			l.ClusterUID, l.Epoch, s.t(v.AsOf()), sum, string(raw), s.t(v.NodesAt.At), s.t(v.PodsAt.At))
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return inventory.ErrBehind
		}
		if l == shard.Candidate {
			shard.Active, shard.Until = l, shard.CandidateUntil
			shard.AbortCandidate()
			if err := s.saveShard(ctx, tx, shard); err != nil {
				return err
			}
		}
		if v.LoadUnits != 0 {
			if _, err := tx.ExecContext(ctx, s.q("UPDATE inventory_owners SET load_units=? WHERE cluster_uid=? AND load_units<>?"), v.LoadUnits, l.ClusterUID, v.LoadUnits); err != nil {
				return err
			}
		}
		return nil
	})
}

func (db inventoryStore) Invalidate(ctx context.Context, l inventory.Lease) error {
	if l.Owner == "" {
		return inventory.ErrFenced
	}
	s := db.db
	return s.tx(ctx, func(tx *sql.Tx) error {
		shard, _, err := s.publishingShard(ctx, tx, l)
		if err != nil {
			return err
		}
		if l == shard.Candidate {
			shard.AbortCandidate()
		} else {
			shard.Until = time.Unix(1, 0)
		}
		return s.saveShard(ctx, tx, shard)
	})
}

func (db inventoryStore) Current(ctx context.Context, cluster string) (inventory.View, int64, error) {
	s := db.db
	return s.readInventory(ctx, s.db, cluster)
}

func (s *Store) readInventory(ctx context.Context, q queryReader, cluster string) (inventory.View, int64, error) {
	var view inventory.View
	var raw []byte
	var hash string
	var epoch int64
	var until, asOf, nodes, pods ts

	clock := "clock_timestamp()"
	args := []any{cluster}
	if s.d == SQLite {
		clock = "?"
		args = []any{s.t(s.now()), cluster}
	}
	var stamp ts
	err := q.QueryRowContext(ctx, s.q(`SELECT s.owner_epoch,s.payload,s.digest,s.as_of,s.nodes_at,s.pods_at,o.lease_until,`+clock+`
 FROM inventory_owners o JOIN inventory_snapshots s ON s.cluster_uid=o.cluster_uid AND s.owner_epoch=o.epoch WHERE o.cluster_uid=?`), args...).Scan(&epoch, &raw, &hash, &asOf, &nodes, &pods, &until, &stamp)
	if errors.Is(err, sql.ErrNoRows) {
		return view, 0, inventory.ErrIncomplete
	}
	if err != nil {
		return view, 0, err
	}
	now := stamp.T
	if !until.T.After(now) || !nodes.Valid || !pods.Valid || hashInventory(raw) != hash || json.Unmarshal(raw, &view) != nil {
		return inventory.View{}, 0, inventory.ErrIncomplete
	}
	if nodes.T.UnixMicro() != view.NodesAt.At.UnixMicro() || pods.T.UnixMicro() != view.PodsAt.At.UnixMicro() ||
		asOf.T.UnixMicro() != view.AsOf().UnixMicro() || view.Validate(now) != nil {
		return inventory.View{}, 0, inventory.ErrIncomplete
	}
	return view, epoch, nil
}

func (s *Store) confirmOccupancy(ctx context.Context, tx *sql.Tx, d quota.Demand, proof []quota.Binding) error {
	// Take the same owner lock as Publish before reading the current epoch.
	var epoch int64
	err := tx.QueryRowContext(ctx, s.q("SELECT epoch FROM inventory_owners WHERE cluster_uid=?"+s.forUpdate()), d.Cluster).Scan(&epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return quota.ErrFenced
	}
	if err != nil {
		return err
	}
	view, current, err := s.readInventory(ctx, tx, d.Cluster)
	if errors.Is(err, inventory.ErrIncomplete) {
		return quota.ErrFenced
	}
	if err != nil {
		return err
	}
	if current != epoch || !view.Reflects(d, proof) {
		return quota.ErrFenced
	}
	return nil
}

func (db inventoryStore) Check(ctx context.Context, cluster string, epoch int64, at time.Time) error {
	return db.db.tx(ctx, func(tx *sql.Tx) error { return db.db.checkInventory(ctx, tx, cluster, epoch, at) })
}

func (s *Store) checkInventory(ctx context.Context, tx *sql.Tx, cluster string, epoch int64, at time.Time) error {
	shard, err := s.lockShard(ctx, tx, cluster)
	if errors.Is(err, sql.ErrNoRows) {
		return inventory.ErrFenced
	}
	if err != nil {
		return err
	}
	now, err := s.inventoryNow(ctx, tx)
	if err != nil {
		return err
	}
	if shard.Active.Epoch != epoch || !shard.Until.After(now) || at.After(now) || now.Sub(at) > inventory.MaxAge {
		return inventory.ErrFenced
	}
	var current, nodes, pods ts
	err = tx.QueryRowContext(ctx, s.q("SELECT as_of,nodes_at,pods_at FROM inventory_snapshots WHERE cluster_uid=? AND owner_epoch=?"), cluster, epoch).Scan(&current, &nodes, &pods)
	if errors.Is(err, sql.ErrNoRows) {
		return inventory.ErrFenced
	}
	if err != nil {
		return err
	}
	if !nodes.Valid || !pods.Valid || current.T.UnixMicro() != min(nodes.T.UnixMicro(), pods.T.UnixMicro()) ||
		current.T.UnixMicro() < at.UnixMicro() || nodes.T.After(now) || pods.T.After(now) || nodes.T.Sub(pods.T).Abs() > inventory.MaxSkew {
		return inventory.ErrFenced
	}
	return nil
}
