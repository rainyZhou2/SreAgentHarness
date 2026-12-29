package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/billing"
	"go-sre-harness/internal/store/pg"
	"go-sre-harness/migrations"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:])
	cancel()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "harness-billing:", err)
		os.Exit(1)
	}
}

func readFile(path string, limit int64) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errors.New("missing or oversized regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("cannot open input file")
	}
	body, err := io.ReadAll(io.LimitReader(f, limit+1))
	if closeErr := f.Close(); err != nil || closeErr != nil || int64(len(body)) > limit {
		return nil, errors.New("cannot read bounded input file")
	}
	return body, nil
}

func trustedKey() (ed25519.PublicKey, error) {
	raw, err := readFile(os.Getenv("HARNESS_BILLING_PUBLIC_KEY"), 8192)
	if err != nil {
		return nil, fmt.Errorf("HARNESS_BILLING_PUBLIC_KEY: %w", err)
	}
	block, rest := pem.Decode(raw)
	if block == nil || block.Type != "PUBLIC KEY" || len(bytes.TrimSpace(rest)) != 0 {
		return nil, errors.New("expected a single PEM public key")
	}
	k, err := x509.ParsePKIXPublicKey(block.Bytes)
	key, ok := k.(ed25519.PublicKey)
	if err != nil || !ok {
		return nil, errors.New("expected an Ed25519 public key")
	}
	return key, nil
}

func secure(host string, conf *tls.Config) bool {
	return filepath.IsAbs(host) || conf != nil && !conf.InsecureSkipVerify && conf.ServerName != ""
}

func openLedger(ctx context.Context) (*pgxpool.Pool, error) {
	dsn := os.Getenv("HARNESS_DATABASE_URL")
	if dsn == "" {
		return nil, errors.New("HARNESS_DATABASE_URL is required")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid database configuration")
	}
	conn := cfg.ConnConfig
	if !secure(conn.Host, conn.TLSConfig) {
		return nil, errors.New("database requires verified TLS or a Unix socket")
	}
	for _, other := range conn.Fallbacks {
		if !secure(other.Host, other.TLSConfig) {
			return nil, errors.New("database fallback requires verified TLS or a Unix socket")
		}
	}
	cfg.MaxConns, cfg.MinConns, cfg.MinIdleConns = 1, 0, 0
	pg.ConfigureWriter(cfg)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("cannot open billing database")
	}
	var scoped bool
	if err = pool.QueryRow(ctx, `SELECT NOT rolsuper AND NOT rolbypassrls AND current_setting('row_security')='on' FROM pg_roles WHERE rolname=current_user`).Scan(&scoped); err != nil || !scoped {
		pool.Close()
		return nil, errors.New("database writer unavailable or role bypasses tenant isolation")
	}
	if version, err := migrations.Current(ctx, pool); err != nil || version < "0054_model_budget" {
		pool.Close()
		return nil, errors.New("incompatible database migration ledger")
	}
	return pool, nil
}

func run(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("harness-billing", flag.ContinueOnError)
	tenant := fs.String("tenant", "", "authorized tenant ID")
	provider := fs.String("provider", "", "authorized provider ID")
	file := fs.String("file", "", "signed billing CSV")
	sig := fs.String("signature", "", "detached binary Ed25519 signature")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *tenant == "" || *provider == "" || *file == "" || *sig == "" {
		return errors.New("require -tenant, -provider, -file and -signature")
	}
	key, err := trustedKey()
	if err != nil {
		return err
	}
	body, err := readFile(*file, billing.MaxBytes)
	if err != nil {
		return fmt.Errorf("billing file: %w", err)
	}
	signature, err := readFile(*sig, ed25519.SignatureSize)
	if err != nil {
		return fmt.Errorf("signature: %w", err)
	}
	statement, err := billing.Verify(body, signature, key, *tenant, *provider)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(pg.WithTenant(ctx, *tenant), 150*time.Second)
	defer cancel()
	pool, err := openLedger(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	n, err := statement.Apply(ctx, pg.New(pool, pg.DefaultConfig()))
	fmt.Printf("statement_sha256=%x signer_sha256=%x acknowledged=%d\n", sha256.Sum256(body), sha256.Sum256(key), n)
	if err != nil {
		var failure *billing.EntryError
		if errors.As(err, &failure) {
			return failure
		}
		return errors.New("cannot read or reconcile billing attempts")
	}
	return nil
}
