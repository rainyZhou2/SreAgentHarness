package rollbackguard

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/capability"
)

const serviceAccount = "/var/run/secrets/kubernetes.io/serviceaccount/"

func Run(ctx context.Context, getenv func(string) string, log *slog.Logger) error {
	host, port := getenv("KUBERNETES_SERVICE_HOST"), getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return errors.New("compensation retirement requires an in-cluster Kubernetes service")
	}
	namespace, err := os.ReadFile(serviceAccount + "namespace")
	if err != nil {
		return fmt.Errorf("read Kubernetes namespace: %w", err)
	}
	name := strings.TrimSpace(string(namespace))
	if name == "" {
		return errors.New("in-cluster Kubernetes namespace is empty")
	}
	client, err := capability.NewClient(capability.HTTPConfig{
		URL: "https://" + net.JoinHostPort(host, port), CAFile: serviceAccount + "ca.crt",
		TokenFile: serviceAccount + "token",
	})
	if err != nil {
		return err
	}
	dsn := getenv("HARNESS_DATABASE_URL")
	if dsn == "" {
		return errors.New("HARNESS_DATABASE_URL is required")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return errors.New("invalid compensation retirement database configuration")
	}
	defer pool.Close()

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	log.Info("waiting for protected compensations to settle")
	for {
		var approved bool
		check, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := pgx.BeginTxFunc(check, pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			return tx.QueryRow(check, `SELECT approve_compensation_scheduler_retirement()`).Scan(&approved)
		})
		cancel()
		if err != nil {
			return fmt.Errorf("check compensation scheduler retirement: %w", err)
		}
		if approved {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	if err := client.Do(ctx, capability.Request{Method: http.MethodPatch,
		Path:        "/api/v1/namespaces/" + url.PathEscape(name) + "/configmaps/harness-compensation-retirement",
		ContentType: "application/merge-patch+json",
		Body:        []byte(`{"data":{"approved":"true"}}`),
	}, nil); err != nil {
		return fmt.Errorf("publish compensation scheduler retirement: %w", err)
	}
	log.Info("compensation scheduler retirement approved")
	return nil
}
