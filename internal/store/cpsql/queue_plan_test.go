package cpsql

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/work"
)

func TestPostgresQueuePlans(t *testing.T) {
	raw := os.Getenv("HARNESS_QUEUE_EXPLAIN")
	if raw == "" {
		t.Skip("HARNESS_QUEUE_EXPLAIN unset")
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 10000 || n > 1000000 || os.Getenv("HARNESS_PG_TEST_URL") == "" {
		t.Fatal("expected test PostgreSQL and 10000..1000000 rows")
	}
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		if s.d != Postgres {
			return
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err = tx.ExecContext(ctx, `INSERT INTO agent_works(id,tenant_id,kind,status,title,goal,goal_hash,template,template_id,template_version,
   create_idempotency_key,create_request_hash,created_at,updated_at,queue,wake_at)
   SELECT gen_random_uuid(), 't'||(i%100), 'incident',CASE WHEN i<=10000 THEN 'ACTIVE' ELSE 'SUCCEEDED' END,
   'plan','{}','h','{}','t',1,i::text,'req',now(),now(),
   (ARRAY['incident-investigate','critical-mitigation','routine-work','batch-evaluation','background-improvement'])[1+((i/100)%5)],
   CASE WHEN i<=10000 THEN now()-i*interval '1 second' END FROM generate_series(1,$1::integer) AS i`, n); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.ExecContext(ctx, "ANALYZE agent_works"); err != nil {
			t.Fatal(err)
		}
		explain := func(label, query string, args ...any) {
			t.Helper()
			rows, err := tx.QueryContext(ctx, s.q("EXPLAIN (ANALYZE,BUFFERS,TIMING OFF) "+query), args...)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var lines strings.Builder
			for rows.Next() {
				var line string
				if err = rows.Scan(&line); err != nil {
					t.Fatal(err)
				}
				lines.WriteString(line + "\n")
			}
			if err = rows.Err(); err != nil {
				t.Fatal(err)
			}
			t.Logf("n=%d %s\n%s", n, label, lines.String())
		}
		const baseline = `SELECT w.id FROM agent_works w WHERE wake_at IS NOT NULL AND wake_at<=now()
   AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED') AND (lease_until IS NULL OR lease_until<now())
   AND NOT EXISTS(SELECT 1 FROM work_revocations r WHERE r.tenant_id=w.tenant_id AND r.work_id=w.id AND r.generation>=w.generation)
   AND queue='incident-investigate' ORDER BY priority DESC,
    (SELECT count(*) FROM agent_works x WHERE x.tenant_id=w.tenant_id AND x.queue=w.queue
    AND x.lease_until IS NOT NULL AND x.lease_until>=now())/1.0,wake_at LIMIT 64 FOR UPDATE SKIP LOCKED`
		explain("baseline selection", baseline)
		s.Fairness = Fairness{FairTenants: true}
		query, args := s.workCandidates(work.QueueIncident, time.Now(), 64)
		query += " FOR UPDATE OF w SKIP LOCKED"
		explain("batch selection", query, args...)
		checkAggregates := func() {
			t.Helper()
			var data []byte
			if err := tx.QueryRowContext(ctx, s.q("EXPLAIN (ANALYZE,BUFFERS,TIMING OFF,FORMAT JSON) "+query), args...).Scan(&data); err != nil {
				t.Fatal(err)
			}
			var plans []struct{ Plan queuePlanNode }
			if err := json.Unmarshal(data, &plans); err != nil || len(plans) != 1 {
				t.Fatalf("unexpected plan: %v, %s", err, data)
			}
			plans[0].Plan.checkAggregation(t)
		}
		checkAggregates()
		if _, err := tx.ExecContext(ctx, `UPDATE agent_works SET lease_owner='busy',lease_until=now()+interval '1 hour'
            WHERE queue='incident-investigate' AND wake_at IS NOT NULL AND create_idempotency_key::int<=2000`); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, "ANALYZE agent_works"); err != nil {
			t.Fatal(err)
		}
		explain("batch with active leases", query, args...)
		checkAggregates()
	})
}

type queuePlanNode struct {
	Kind  string `json:"Node Type"`
	Index string `json:"Index Name"`
	Loops int    `json:"Actual Loops"`
	Plans []queuePlanNode
}

func (node queuePlanNode) checkAggregation(t *testing.T) {
	t.Helper()
	if node.Loops > 1 && (node.Kind == "Aggregate" || node.Index == "idx_work_active_leases") {
		t.Errorf("fair queue recomputed tenant lease totals %d times", node.Loops)
	}
	for _, child := range node.Plans {
		child.checkAggregation(t)
	}
}
