package pg

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestWriterRechecksPooledRoleAndTenant(t *testing.T) {
	_, _, url := pgTestStores(t)
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	ConfigureWriter(cfg)
	if cfg.ConnConfig.ValidateConnect == nil || cfg.ConnConfig.ConnectTimeout <= 0 {
		t.Fatal("unbounded or unchecked writer dial")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	c, err := p.Acquire(WithTenant(ctx, "first"))
	if err != nil {
		t.Fatal(err)
	}
	old := c.Conn().PgConn().PID()
	_, err = c.Exec(ctx, "SET default_transaction_read_only=on")
	c.Release()
	if err != nil {
		t.Fatal(err)
	}
	var pid uint32
	var tenant string
	if err = p.QueryRow(WithTenant(ctx, "next"), "SELECT pg_backend_pid(),current_setting('app.tenant_id')").Scan(&pid, &tenant); err != nil {
		t.Fatal(err)
	}
	if pid == old || tenant != "next" {
		t.Fatalf("reused read-only backend or wrong scope %d -> %d, tenant %s", old, pid, tenant)
	}
}

func TestWriterPreservesConnectionConstraints(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("postgres://a:5432,b:5432/h?sslmode=verify-full&target_session_attrs=primary&connect_timeout=2")
	if err != nil {
		t.Fatal(err)
	}
	ConfigureWriter(cfg)
	if cfg.ConnConfig.ConnectTimeout != 2*time.Second || len(cfg.ConnConfig.Fallbacks) != 1 || cfg.ConnConfig.Fallbacks[0].TLSConfig.ServerName != "b" {
		t.Fatal("lost failover connection settings")
	}
}

func TestWriterBoundsIdleConnectionPing(t *testing.T) {
	for _, tc := range []struct {
		dsn  string
		want time.Duration
	}{
		{"postgres://localhost/h", 2 * time.Second},
		{"postgres://localhost/h?pool_ping_timeout=450ms", 450 * time.Millisecond},
	} {
		cfg, err := pgxpool.ParseConfig(tc.dsn)
		if err != nil {
			t.Fatal(err)
		}
		ConfigureWriter(cfg)
		if cfg.PingTimeout != tc.want {
			t.Errorf("stale writer ping bound = %v, want %v", cfg.PingTimeout, tc.want)
		}
	}
}
