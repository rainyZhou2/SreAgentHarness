package pg

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"go-sre-harness/internal/eval"
)

func TestDatasetFreezeSerializesCaseInsertion(t *testing.T) {
	admin, app, _ := pgTestStores(t)
	tenant := uuid.NewString()
	ctx := WithTenant(t.Context(), tenant)
	ds, err := app.CreateDataset(ctx, tenant, "case-set", "operator")
	if err != nil {
		t.Fatal(err)
	}
	tx, err := admin.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `UPDATE evaluation_datasets SET status='FROZEN' WHERE id=$1`, ds.ID); err != nil {
		t.Fatal(err)
	}
	writer := New(app.pool, Config{LockTimeout: 50 * time.Millisecond, TxRetries: -1})
	_, added, err := writer.AddCase(ctx, tenant, ds.ID, eval.Case{Key: "late", Split: "holdout", RecordingRef: "ref", OccurredAt: time.Now()})
	var dbErr *pgconn.PgError
	if added || !errors.As(err, &dbErr) || dbErr.Code != "55P03" {
		t.Fatalf("write crossed freeze boundary: added=%v err=%v", added, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err = app.AddCase(ctx, tenant, ds.ID, eval.Case{Key: "late"}); !errors.Is(err, eval.ErrInvalid) {
		t.Fatalf("late addition: %v", err)
	}
	cases, err := app.ListCases(ctx, tenant, ds.ID, "")
	if err != nil || len(cases) != 0 {
		t.Fatalf("frozen cases changed: %+v err=%v", cases, err)
	}
}
