package cpsql

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/quota"
)

type placementKeys struct{ device, pool, claim string }

func capacityKeys(r action.Record, n quota.Demand) placementKeys {
	resource := n.Device
	if n.Resource == quota.ResourceTraffic {
		resource = n.Scope
	}
	device := cpkit.MustHash([]string{n.Resource, n.Cluster, resource})
	return placementKeys{device, cpkit.MustHash([]string{device, r.TenantID, n.Scope}), cpkit.MustHash([]string{r.TenantID, r.ID, n.Scope})}
}

func (s *Store) queueCapacity(ctx context.Context, r action.Record) error {
	for _, n := range r.Resources {
		if n.Cluster == "" {
			continue
		}
		k := capacityKeys(r, n)
		now := s.now()
		_, err := s.db.ExecContext(ctx, s.q(`INSERT INTO capacity_waiters(pool_key,claim_key,priority,queued_at,expires_at)
    SELECT ?,?,w.priority,?,? FROM agent_works w JOIN work_actions a ON a.work_id=w.id AND a.tenant_id=w.tenant_id
    WHERE a.tenant_id=? AND a.id=? AND a.state='READY' AND w.generation=a.generation AND w.status='ACTIVE'
    ON CONFLICT(pool_key,claim_key) DO UPDATE SET priority=excluded.priority,expires_at=excluded.expires_at,
    queued_at=CASE WHEN capacity_waiters.expires_at<=excluded.queued_at THEN excluded.queued_at ELSE capacity_waiters.queued_at END`),
			k.pool, k.claim, s.t(now), s.t(now.Add(45*time.Second)), r.TenantID, r.ID)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) checkCapacityTurn(ctx context.Context, tx *sql.Tx, k placementKeys, priority int, now time.Time) error {
	rows, err := tx.QueryContext(ctx, s.q(`SELECT claim_key,priority,queued_at FROM capacity_waiters WHERE pool_key=? AND expires_at>?
 ORDER BY queued_at,claim_key`), k.pool, s.t(now))
	if err != nil {
		return err
	}
	defer rows.Close()
	best := ""
	score := priority
	for rows.Next() {
		var key string
		var p int
		var at ts
		if err := rows.Scan(&key, &p, &at); err != nil {
			return err
		}
		p += max(0, int(now.Sub(at.T)/time.Minute))
		if p > score || best == "" && p == score {
			best, score = key, p
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if best != "" && best != k.claim {
		return fmt.Errorf("%w: higher priority request waiting", quota.ErrExhausted)
	}
	return nil
}

// Serialize physical inventory across tenants. Only opaque keys and unit counts
// enter the shared tables; action details remain in the tenant ledger.
func (s *Store) reservePlacement(ctx context.Context, tx *sql.Tx, r action.Record, q quota.Quote, priority int) error {
	k := capacityKeys(r, q.Demand)
	if _, err := tx.ExecContext(ctx, s.q(`INSERT INTO shared_capacity(device_key,verified_at) VALUES(?,?) ON CONFLICT(device_key) DO NOTHING`), k.device, s.t(time.Unix(0, 0))); err != nil {
		return err
	}
	var verified ts
	if err := tx.QueryRowContext(ctx, s.q("SELECT verified_at FROM shared_capacity WHERE device_key=?"+s.forUpdate()), k.device).Scan(&verified); err != nil {
		return err
	}
	if q.InventoryEpoch > 0 {
		if err := s.checkInventory(ctx, tx, q.Cluster, q.InventoryEpoch, q.InventoryAsOf); err != nil {
			return err
		}
	}
	now := s.now()
	if !q.ObservedAt.After(verified.T) || now.Sub(q.ObservedAt) > quota.MaxObservationAge {
		return fmt.Errorf("%w: refresh physical inventory", quota.ErrExhausted)
	}
	if err := s.checkCapacityTurn(ctx, tx, k, priority, now); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, s.q("SELECT node_key,SUM(units) FROM capacity_claims WHERE device_key=? GROUP BY node_key"), k.device)
	if err != nil {
		return err
	}
	defer rows.Close()
	held := map[string]int64{}
	var total int64
	for rows.Next() {
		var key string
		var units int64
		if err := rows.Scan(&key, &units); err != nil {
			return err
		}
		held[key] = units
		total += units
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if q.Resource == quota.ResourceTraffic {
		if q.Available-total < q.Units {
			return fmt.Errorf("%w: remote capacity reserved", quota.ErrExhausted)
		}
		if _, err := tx.ExecContext(ctx, s.q("INSERT INTO capacity_claims(device_key,claim_key,node_key,units) VALUES(?,?,?,?)"), k.device, k.claim, k.device, q.Units); err != nil {
			return err
		}
	} else if err := s.reserveNodes(ctx, tx, q, k, held, total); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, s.q("DELETE FROM capacity_waiters WHERE pool_key=? AND claim_key=?"), k.pool, k.claim)
	return err
}

func (s *Store) reserveNodes(ctx context.Context, tx *sql.Tx, q quota.Quote, k placementKeys, held map[string]int64, total int64) error {
	if q.PhysicalLimit > 0 && q.PhysicalLimit-total < q.Units {
		return fmt.Errorf("%w: cluster GPU headroom reserved", quota.ErrExhausted)
	}
	nodes := slices.Clone(q.Nodes)
	for j := range nodes {
		n := &nodes[j]
		n.UID = cpkit.MustHash([]string{k.device, n.UID})
		n.Free = max(0, n.Free-held[n.UID]) / q.PerReplica * q.PerReplica
	}
	slices.SortFunc(nodes, func(a, b quota.NodeCapacity) int {
		if c := cmp.Compare(a.Free, b.Free); c != 0 {
			return c
		}
		return cmp.Compare(a.UID, b.UID)
	})
	remaining := q.Units
	for _, n := range nodes {
		units := min(remaining, n.Free)
		if units == 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx, s.q("INSERT INTO capacity_claims(device_key,claim_key,node_key,units) VALUES(?,?,?,?)"), k.device, k.claim, n.UID, units); err != nil {
			return err
		}
		remaining -= units
		if remaining == 0 {
			break
		}
	}
	if remaining > 0 {
		return fmt.Errorf("%w: no unreserved node fits the replica", quota.ErrExhausted)
	}
	return nil
}

func (s *Store) releasePlacement(ctx context.Context, tx *sql.Tx, r action.Record, n quota.Demand) error {
	k := capacityKeys(r, n)
	now := s.t(s.now())
	res, err := tx.ExecContext(ctx, s.q(`UPDATE shared_capacity SET verified_at=CASE WHEN ? AND verified_at<? THEN ? ELSE verified_at END WHERE device_key=?`), r.State != action.StateFailed, now, now, k.device)
	if err != nil {
		return err
	}
	if count, err := res.RowsAffected(); err != nil || count != 1 {
		return quota.ErrFenced
	}
	var held int64
	if err := tx.QueryRowContext(ctx, s.q("SELECT COALESCE(SUM(units),0) FROM capacity_claims WHERE device_key=? AND claim_key=?"), k.device, k.claim).Scan(&held); err != nil {
		return err
	}
	if held != n.Units {
		return quota.ErrFenced
	}
	_, err = tx.ExecContext(ctx, s.q("DELETE FROM capacity_claims WHERE device_key=? AND claim_key=?"), k.device, k.claim)
	return err
}

func (s *Store) hasCapacityBinding(ctx context.Context, tx *sql.Tx, k placementKeys, units int64) (bool, error) {
	var bound int64
	if err := tx.QueryRowContext(ctx, s.q("SELECT COUNT(*) FROM capacity_bindings WHERE device_key=? AND claim_key=?"), k.device, k.claim).Scan(&bound); err != nil {
		return false, err
	}
	if bound != 0 && bound != units {
		return false, quota.ErrFenced
	}
	return bound == units, nil
}

func (s *Store) reflectCapacity(ctx context.Context, tx *sql.Tx, r action.Record) error {
	if r.Inspect == nil || len(r.Inspect.Bindings) == 0 || (r.State != action.StateApplied && r.State != action.StateVerifying && r.State != action.StateVerified && r.State != action.StateDegraded) {
		return nil
	}
	for _, n := range r.Resources {
		if n.InventoryEpoch == 0 {
			continue
		}
		k := capacityKeys(r, n)
		bound, err := s.hasCapacityBinding(ctx, tx, k, n.Units)
		if err != nil {
			return err
		}
		if bound {
			continue
		}
		if r.DispatchedAt == nil || r.Inspect.Applied == nil || !*r.Inspect.Applied {
			return quota.ErrFenced
		}
		if err := n.ValidateBindings(r.TargetUID, r.TargetVersion, *r.DispatchedAt, s.now(), r.Inspect.Bindings); err != nil {
			return err
		}
		if err := s.releaseActionUnits(ctx, tx, r, n); err != nil {
			return err
		}
		if err := s.confirmOccupancy(ctx, tx, n, r.Inspect.Bindings); err != nil {
			return err
		}
		key := func(value string) string { return cpkit.MustHash([]string{k.device, value}) }
		for _, b := range r.Inspect.Bindings {
			_, err := tx.ExecContext(ctx, s.q(`INSERT INTO capacity_bindings(device_key,claim_key,node_key,pod_key,instance_key,parent_key,layout_key,target_key,observed_at)
   VALUES(?,?,?,?,?,?,?,?,?)`), k.device, k.claim, key(b.NodeUID), key(b.PodUID), key(b.Instance), key(b.Parent), key(b.Layout), cpkit.MustHash([]string{k.device, b.TargetUID, b.Generation}), s.t(b.ObservedAt))
			if err != nil {
				return err
			}
		}
	}
	return nil
}
