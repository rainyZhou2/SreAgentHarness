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
	if cluster == "" || owner == "" || len(cluster) > 256 || len(owner) > 256 {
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
		var previous string
		var until ts
		var epoch int64
		err = tx.QueryRowContext(ctx, s.q("SELECT owner_id,epoch,lease_until FROM inventory_owners WHERE cluster_uid=?"+s.forUpdate()), cluster).Scan(&previous, &epoch, &until)
		if err != nil {
			return err
		}
		now, err := s.inventoryNow(ctx, tx)
		if err != nil {
			return err
		}
		if until.T.After(now) {
			if previous != owner {
				return inventory.ErrFenced
			}
		} else if added == 0 {
			epoch++
		}
		_, err = tx.ExecContext(ctx, s.q("UPDATE inventory_owners SET owner_id=?,epoch=?,lease_until=? WHERE cluster_uid=?"), owner, epoch, s.t(now.Add(inventory.LeaseTTL)), cluster)
		out.Epoch = epoch
		return err
	})
	if err != nil {
		return inventory.Lease{}, err
	}
	return out, nil
}

func (s *Store) inventoryFence(ctx context.Context, tx *sql.Tx, lease inventory.Lease) (time.Time, error) {
	var until ts
	var owner string
	var epoch int64
	err := tx.QueryRowContext(ctx, s.q("SELECT owner_id,epoch,lease_until FROM inventory_owners WHERE cluster_uid=?"+s.forUpdate()), lease.ClusterUID).Scan(&owner, &epoch, &until)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, inventory.ErrFenced
	}
	if err != nil {
		return time.Time{}, err
	}
	now, err := s.inventoryNow(ctx, tx)
	if err != nil {
		return time.Time{}, err
	}
	if epoch != lease.Epoch || lease.Owner != "" && lease.Owner != owner || !until.T.After(now) {
		return time.Time{}, inventory.ErrFenced
	}
	return now, nil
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
	if len(raw) > 16<<20 {
		return inventory.ErrIncomplete
	}
	sum := hashInventory(raw)
	s := db.db
	return s.tx(ctx, func(tx *sql.Tx) error {
		now, err := s.inventoryFence(ctx, tx, l)
		if err != nil {
			return err
		}
		if err := v.Validate(now); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, s.q(`INSERT INTO inventory_snapshots(cluster_uid,owner_epoch,as_of,digest,payload) VALUES(?,?,?,?,?)
   ON CONFLICT(cluster_uid) DO UPDATE SET owner_epoch=excluded.owner_epoch,as_of=excluded.as_of,digest=excluded.digest,payload=excluded.payload
    WHERE inventory_snapshots.owner_epoch<excluded.owner_epoch OR inventory_snapshots.as_of<excluded.as_of OR inventory_snapshots.digest=excluded.digest`), l.ClusterUID, l.Epoch, s.t(v.AsOf()), sum, string(raw))
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return inventory.ErrFenced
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
		if _, err := s.inventoryFence(ctx, tx, l); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, s.q("UPDATE inventory_owners SET lease_until=? WHERE cluster_uid=?"), s.t(time.Unix(1, 0)), l.ClusterUID)
		return err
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
	var until, asOf ts

	clock := "clock_timestamp()"
	args := []any{cluster}
	if s.d == SQLite {
		clock = "?"
		args = []any{s.t(s.now()), cluster}
	}
	var stamp ts
	err := q.QueryRowContext(ctx, s.q(`SELECT s.owner_epoch,s.payload,s.digest,s.as_of,o.lease_until,`+clock+`
 FROM inventory_owners o JOIN inventory_snapshots s ON s.cluster_uid=o.cluster_uid AND s.owner_epoch=o.epoch WHERE o.cluster_uid=?`), args...).Scan(&epoch, &raw, &hash, &asOf, &until, &stamp)
	if errors.Is(err, sql.ErrNoRows) {
		return view, 0, inventory.ErrIncomplete
	}
	if err != nil {
		return view, 0, err
	}
	now := stamp.T
	if !until.T.After(now) || hashInventory(raw) != hash || json.Unmarshal(raw, &view) != nil || asOf.T.UnixMicro() != view.AsOf().UnixMicro() || view.Validate(now) != nil {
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
	now, err := s.inventoryFence(ctx, tx, inventory.Lease{ClusterUID: cluster, Epoch: epoch})
	if err != nil {
		return err
	}
	if at.After(now) || now.Sub(at) > inventory.MaxAge {
		return inventory.ErrFenced
	}
	var current ts
	err = tx.QueryRowContext(ctx, s.q("SELECT as_of FROM inventory_snapshots WHERE cluster_uid=? AND owner_epoch=?"), cluster, epoch).Scan(&current)
	if errors.Is(err, sql.ErrNoRows) {
		return inventory.ErrFenced
	}
	if err != nil {
		return err
	}
	if current.T.UnixMicro() < at.UnixMicro() || current.T.After(now) {
		return inventory.ErrFenced
	}
	return nil
}
