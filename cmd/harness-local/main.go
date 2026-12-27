// Command harness-local runs the single-process, SQLite-backed harness used by
// the desktop local runtime. It intentionally has no PostgreSQL, NATS or
// plugin-host dependency.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"go-sre-harness/internal/localapp"
	"go-sre-harness/internal/localcli"
	// The v2 simulator (work_extensions: ["sre-sim"]); no external services.
	_ "go-sre-harness/plugins/srework"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	dataDir := localapp.DataDirFromEnv(os.Getenv)
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		code := localcli.Storage(ctx, os.Args[1], os.Args[2:], dataDir, os.Stdout, os.Stderr)
		stop()
		os.Exit(code)
	}
	cfg := localapp.Config{
		DataDir:   dataDir,
		HTTPAddr:  os.Getenv("HARNESS_HTTP_ADDR"),
		TokenFile: os.Getenv("HARNESS_AUTH_TOKENS_FILE"),
		Log:       log,
	}
	if err := localapp.Run(ctx, cfg); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "harness-local:", err)
		os.Exit(1)
	}
}
