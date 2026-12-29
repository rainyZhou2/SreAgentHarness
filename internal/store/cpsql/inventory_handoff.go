package cpsql

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/inventory"
)

const sqliteInventoryHandoff = `ALTER TABLE inventory_owners ADD COLUMN candidate_id text NOT NULL DEFAULT '';
ALTER TABLE inventory_owners ADD COLUMN candidate_epoch INTEGER NOT NULL DEFAULT 0 CHECK (candidate_epoch >= 0);
ALTER TABLE inventory_owners ADD COLUMN candidate_until INTEGER;
ALTER TABLE inventory_owners ADD COLUMN load_units integer NOT NULL DEFAULT 1 CHECK (load_units BETWEEN 1 AND 2048);
ALTER TABLE inventory_snapshots ADD COLUMN nodes_at INTEGER;
ALTER TABLE inventory_snapshots ADD COLUMN pods_at INTEGER;

CREATE TABLE inventory_collectors (
    owner_id text NOT NULL CHECK (owner_id <> ''),
    cluster_uid text NOT NULL CHECK (cluster_uid <> ''),
    capacity integer NOT NULL CHECK (capacity BETWEEN 1 AND 10000),
    valid_until INTEGER NOT NULL,
    PRIMARY KEY (owner_id, cluster_uid)
);`

func (db inventoryStore) Rebalance(ctx context.Context, c inventory.Collector) ([]inventory.Lease, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	s := db.db
	uids := slices.Clone(c.Clusters)
	slices.Sort(uids)
	var leases []inventory.Lease
	err := s.tx(ctx, func(tx *sql.Tx) error {
		leases = nil
		// Serialize the bounded membership round only. Publication and dispatch
		// use per-cluster owner locks, never the registration table.
		if s.d == Postgres {
			if _, err := tx.ExecContext(ctx, "LOCK TABLE inventory_collectors IN SHARE ROW EXCLUSIVE MODE"); err != nil {
				return err
			}
		}
		now, err := s.inventoryNow(ctx, tx)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.q("DELETE FROM inventory_collectors WHERE owner_id=? OR valid_until<=?"), c.ID, s.t(now)); err != nil {
			return err
		}
		if len(uids) == 0 {
			return nil
		}
		args := make([]any, 0, len(uids)*4)
		until := s.t(now.Add(inventory.LeaseTTL))
		for _, uid := range uids {
			args = append(args, c.ID, uid, c.Capacity, until)
		}
		values := strings.TrimSuffix(strings.Repeat("(?,?,?,?),", len(uids)), ",")
		if _, err := tx.ExecContext(ctx, s.q("INSERT INTO inventory_collectors(owner_id,cluster_uid,capacity,valid_until) VALUES "+values), args...); err != nil {
			return err
		}
		plan, err := s.inventoryPlan(ctx, tx)
		if err != nil {
			return err
		}
		current, err := s.lockInventoryShards(ctx, tx, uids)
		if err != nil {
			return err
		}
		stamp, err := s.inventoryNow(ctx, tx)
		if err != nil {
			return err
		}
		busy, err := s.coldInventory(ctx, tx, stamp)
		if err != nil {
			return err
		}
		changes := make([]inventory.Shard, 0, len(uids))
		for _, uid := range uids {
			shard := current[uid]
			if shard.Active.Owner != c.ID && shard.Candidate.Owner != c.ID && plan[uid] != c.ID {
				continue
			}
			lease, started := shard.Reconcile(stamp, uid, c.ID, plan[uid], len(busy) < inventory.MaxColdStarts && !busy[uid])
			if shard != current[uid] {
				changes = append(changes, shard)
			}
			if started {
				busy[uid] = true
			}
			if lease.Owner != "" {
				leases = append(leases, lease)
			}
		}
		return s.writeAssignments(ctx, tx, changes)
	})
	if err != nil {
		return nil, err
	}
	return leases, nil
}

func (s *Store) inventoryPlan(ctx context.Context, tx *sql.Tx) (map[string]string, error) {
	rows, err := tx.QueryContext(ctx, s.q(`SELECT m.owner_id,m.cluster_uid,m.capacity,coalesce(o.load_units,1)
      FROM inventory_collectors m LEFT JOIN inventory_owners o ON o.cluster_uid=m.cluster_uid
      ORDER BY m.owner_id,m.cluster_uid LIMIT ?`), inventory.MaxCollectors*inventory.MaxClusters+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var members []inventory.Collector
	loads := map[string]int{}
	for rows.Next() {
		var id, uid string
		var weight, cost int
		if err := rows.Scan(&id, &uid, &weight, &cost); err != nil {
			return nil, err
		}
		if len(members) == 0 || members[len(members)-1].ID != id {
			members = append(members, inventory.Collector{ID: id, Capacity: weight})
		}
		m := &members[len(members)-1]
		if m.Capacity != weight {
			return nil, inventory.ErrScope
		}
		m.Clusters = append(m.Clusters, uid)
		loads[uid] = cost
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return inventory.Assign(members, loads)
}

func (s *Store) coldInventory(ctx context.Context, tx *sql.Tx, now time.Time) (map[string]bool, error) {
	rows, err := tx.QueryContext(ctx, s.q(`SELECT o.cluster_uid FROM inventory_owners o LEFT JOIN inventory_snapshots v
        ON o.cluster_uid=v.cluster_uid AND o.epoch=v.owner_epoch
        WHERE o.candidate_until>? OR (o.lease_until>? AND v.cluster_uid IS NULL) LIMIT ?`), s.t(now), s.t(now), inventory.MaxColdStarts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	busy := map[string]bool{}
	for rows.Next() {
		var uid string
		if err := rows.Scan(&uid); err != nil {
			return nil, err
		}
		busy[uid] = true
	}
	return busy, rows.Err()
}

const shardColumns = "cluster_uid,owner_id,epoch,lease_until,candidate_id,candidate_epoch,candidate_until"

func scanShard(row rowScanner) (inventory.Shard, error) {
	var shard inventory.Shard
	var until, candidateUntil ts
	err := row.Scan(&shard.Active.ClusterUID, &shard.Active.Owner, &shard.Active.Epoch, &until, &shard.Candidate.Owner, &shard.Candidate.Epoch, &candidateUntil)
	if err != nil {
		return inventory.Shard{}, err
	}
	shard.Candidate.ClusterUID = shard.Active.ClusterUID
	shard.Until, shard.CandidateUntil = until.T, candidateUntil.T
	return shard, nil
}

func (s *Store) lockShard(ctx context.Context, tx *sql.Tx, uid string) (inventory.Shard, error) {
	return scanShard(tx.QueryRowContext(ctx, s.q("SELECT "+shardColumns+" FROM inventory_owners WHERE cluster_uid=?"+s.forUpdate()), uid))
}

func (s *Store) lockInventoryShards(ctx context.Context, tx *sql.Tx, uids []string) (map[string]inventory.Shard, error) {
	rows, err := tx.QueryContext(ctx, s.q("SELECT "+shardColumns+" FROM inventory_owners WHERE cluster_uid IN ("+placeholders(len(uids))+") ORDER BY cluster_uid"+s.forUpdate()), anys(uids)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	current := make(map[string]inventory.Shard, len(uids))
	for rows.Next() {
		shard, err := scanShard(rows)
		if err != nil {
			return nil, err
		}
		current[shard.Active.ClusterUID] = shard
	}
	return current, rows.Err()
}

func (s *Store) writeAssignments(ctx context.Context, tx *sql.Tx, changes []inventory.Shard) error {
	if len(changes) == 0 {
		return nil
	}
	args := make([]any, 0, len(changes)*7)
	for _, shard := range changes {
		args = append(args, shard.Active.ClusterUID, shard.Active.Owner, shard.Active.Epoch, s.t(shard.Until), shard.Candidate.Owner, shard.Candidate.Epoch, s.tp(&shard.CandidateUntil))
	}
	values := strings.TrimSuffix(strings.Repeat("(?,?,?,?,?,?,?),", len(changes)), ",")
	// A concurrent legacy Acquire may have inserted a previously absent row.
	res, err := tx.ExecContext(ctx, s.q("INSERT INTO inventory_owners("+shardColumns+") VALUES "+values+`
        ON CONFLICT(cluster_uid) DO UPDATE SET lease_until=excluded.lease_until,candidate_id=excluded.candidate_id,
        candidate_epoch=excluded.candidate_epoch,candidate_until=excluded.candidate_until
        WHERE inventory_owners.owner_id=excluded.owner_id AND inventory_owners.epoch=excluded.epoch`), args...)
	if err != nil {
		return err
	}
	count, err := res.RowsAffected()
	if err == nil && int(count) != len(changes) {
		return inventory.ErrFenced
	}
	return err
}

func (s *Store) saveShard(ctx context.Context, tx *sql.Tx, shard inventory.Shard) error {
	_, err := tx.ExecContext(ctx, s.q(`UPDATE inventory_owners SET owner_id=?,epoch=?,lease_until=?,candidate_id=?,candidate_epoch=?,candidate_until=? WHERE cluster_uid=?`),
		shard.Active.Owner, shard.Active.Epoch, s.t(shard.Until), shard.Candidate.Owner, shard.Candidate.Epoch, s.tp(&shard.CandidateUntil), shard.Active.ClusterUID)
	return err
}

func (s *Store) publishingShard(ctx context.Context, tx *sql.Tx, l inventory.Lease) (inventory.Shard, time.Time, error) {
	shard, err := s.lockShard(ctx, tx, l.ClusterUID)
	if errors.Is(err, sql.ErrNoRows) {
		return shard, time.Time{}, inventory.ErrFenced
	}
	if err != nil {
		return shard, time.Time{}, err
	}
	now, err := s.inventoryNow(ctx, tx)
	if err != nil {
		return shard, time.Time{}, err
	}
	if !shard.Holds(l, now) {
		return shard, now, inventory.ErrFenced
	}
	return shard, now, nil
}
