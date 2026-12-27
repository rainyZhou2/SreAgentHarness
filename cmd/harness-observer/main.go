package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go-sre-harness/internal/experiment"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("observer stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) (err error) {
	raw, err := os.ReadFile("/config/config.json")
	if err != nil {
		return err
	}
	cfg, err := experiment.Parse(raw)
	if err != nil {
		return err
	}
	token, err := os.ReadFile("/auth/token")
	if err != nil {
		return err
	}
	ca, err := os.ReadFile("/trust/ca.crt")
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return errors.New("invalid experiment CA")
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.MaxConnsPerHost = 2
	tr.MaxResponseHeaderBytes = 16 << 10
	tr.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: 3 * time.Second}
	observer, err := experiment.Open(ctx, cfg, client, strings.TrimSpace(string(token)), "/data/receipts.db")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, observer.Close()) }()
	srv := http.Server{Addr: ":8443", Handler: observer, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12}, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServeTLS("/tls/tls.crt", "/tls/tls.key") }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 26*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			return errors.Join(err, srv.Close())
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
