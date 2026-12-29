package app

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/pg"
	"go-sre-harness/internal/workapi"
)

// Drop the acknowledgement after PostgreSQL has committed. The next attempt must
// reconcile with that durable row, even when it uses a different pool connection.
type lostAckConnector struct {
	driver.Connector
	work, event atomic.Bool
}

func (c *lostAckConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &lostAckConn{Conn: conn.(*stdlib.Conn), faults: c}, nil
}

type lostAckConn struct {
	*stdlib.Conn
	faults      *lostAckConnector
	eventInsert bool
}

func (c *lostAckConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	c.eventInsert = false
	return &lostAckTx{tx, c}, nil
}

type lostAckTx struct {
	driver.Tx
	conn *lostAckConn
}

func (tx *lostAckTx) Commit() error {
	err := tx.Tx.Commit()
	fail := &tx.conn.faults.work
	if tx.conn.eventInsert {
		fail = &tx.conn.faults.event
	}
	if err == nil && fail.CompareAndSwap(true, false) {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (c *lostAckConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if strings.HasPrefix(q, "INSERT INTO event_inbox ") {
		c.eventInsert = true
	}
	return c.Conn.QueryContext(ctx, q, args)
}

func TestTeamAdmissionLostAcknowledgement(t *testing.T) {
	admin := singleWriterPool(t)
	tenant, key := cpkit.NewID(), cpkit.NewID()
	if err := pg.New(admin, pg.Config{}).BindRole(t.Context(), tenant, "ops", auth.Operator, "admin"); err != nil {
		t.Fatal(err)
	}
	writer := admin.Config()
	// Fail one checkout. pgx can retry a ValidateConnect failure on another address.
	prepare := writer.PrepareConn
	var demoted atomic.Bool
	writer.PrepareConn = func(ctx context.Context, conn *pgx.Conn) (bool, error) {
		if demoted.CompareAndSwap(false, true) {
			return false, pgconn.ErrStandbyConnection
		}
		return prepare(ctx, conn)
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), writer)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	faults := &lostAckConnector{Connector: stdlib.GetPoolConnector(pool)}
	db := sql.OpenDB(faults)
	db.SetMaxIdleConns(0)
	control := cpsql.OpenPostgres(db, nil)
	t.Cleanup(func() {
		if err := control.Close(); err != nil {
			t.Error(err)
		}
	})
	tok, err := auth.NewStaticTokens([]auth.StaticToken{{SHA256: auth.HashToken(key), Tenant: tenant, Subject: "ops"}})
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := orchestration.NewCatalog(nil)
	if err != nil {
		t.Fatal(err)
	}
	router, err := eventing.NewRouter(nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := &api.Server{Auth: &auth.Chain{Authenticators: []auth.Authenticator{tok}, Roles: pg.New(pool, pg.Config{})}, Metrics: obs.NewMetrics()}
	cfg, err := databaseConfig(func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	srv.Admission = cfg.admission(srv.Metrics.Reg)
	ingestor := &orchestration.Ingestor{Store: control, Router: router, Catalog: catalog}
	srv.Extend(&workapi.API{Store: control, Service: &orchestration.Service{Store: control, Catalog: catalog}, Ingestor: ingestor})
	h := srv.Handler()
	request := func(path, body string, want int) string {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("Idempotency-Key", key)
		r.Header.Set("Authorization", "Bearer "+key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("%s: want %d, got %d %s", path, want, w.Code, w.Body.String())
		}
		var record struct {
			ID      string `json:"id"`
			InboxID string `json:"inbox_id"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		return record.ID + record.InboxID
	}
	const body = `{"kind":"incident","goal":{"intent":"mitigate","subject_refs":["service://prod/checkout"]}}`
	const event = `{"schema_version":2,"event_id":"a1","source_id":"am","type":"alert.firing","subject_ref":"service://prod/checkout","dedup_key":"fp"}`
	faults.work.Store(true)
	id := request("/api/works", body, http.StatusOK)
	if got := request("/api/works", body, http.StatusOK); got == "" || got != id || faults.work.Load() {
		t.Errorf("work id after lost commit %q, replay %q", id, got)
	}
	request("/api/works", strings.Replace(body, "mitigate", "investigate", 1), http.StatusUnprocessableEntity)
	faults.event.Store(true)
	inbox := request("/api/events", event, http.StatusOK)
	if got := request("/api/events", event, http.StatusOK); got == "" || got != inbox || faults.event.Load() {
		t.Errorf("event id after lost insert %q, replay %q", inbox, got)
	}
	var works, created, events, attempts int
	if err := pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM agent_works WHERE tenant_id=$1),
      (SELECT count(*) FROM work_events WHERE tenant_id=$1 AND type='work.created'),
      count(*),coalesce(sum(attempts),0) FROM event_inbox WHERE tenant_id=$1`, tenant).Scan(&works, &created, &events, &attempts); err != nil || works != 1 || created != 1 || events != 1 || attempts != 0 {
		t.Errorf("works=%d created=%d events=%d attempts=%d err=%v", works, created, events, attempts, err)
	}
	received, err := control.GetEvent(t.Context(), tenant, inbox)
	if err != nil || received.LeaseUntil != nil || received.State != eventing.StateNew {
		t.Errorf("reconciled receipt cannot be claimed: %+v, %v", received, err)
	}
	if err := ingestor.Process(t.Context(), received); err != nil {
		t.Fatal(err)
	}
	done, err := control.GetEvent(t.Context(), tenant, inbox)
	if err != nil || done.Attempts != 1 || done.State != eventing.StateIgnored || done.LeaseEpoch != 2 {
		t.Errorf("unexpected recovery: %+v, %v", done, err)
	}
	var metrics strings.Builder
	srv.Metrics.Reg.Write(t.Context(), &metrics)
	for _, op := range []string{"roles", "work", "event"} {
		for _, result := range []string{"retry", "recovered"} {
			want := fmt.Sprintf("harness_db_admission_total{operation=%q,result=%q} 1\n", op, result)
			if !strings.Contains(metrics.String(), want) {
				t.Errorf("expected exactly one %s for %s", result, op)
			}
		}
	}
}

func TestAdmissionConfiguration(t *testing.T) {
	for name, value := range map[string]string{"HARNESS_DB_ADMISSION_TIMEOUT": "6m", "HARNESS_DB_ADMISSION_LIMIT": "0"} {
		_, err := databaseConfig(func(key string) string {
			if key == name {
				return value
			}
			return ""
		})
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("invalid %s accepted: %v", name, err)
		}
	}
}
