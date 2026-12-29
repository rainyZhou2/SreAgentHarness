package localapp

import (
	"context"
	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/plugin"
	"log/slog"
	"os"
	"time"
)

func configuredRoutes(ctx context.Context, log *slog.Logger) (gateway.RoutePolicy, []gateway.Provider, func(), error) {
	specs, err := plugin.ModelSpecs(os.Getenv)
	if err != nil {
		return gateway.RoutePolicy{}, nil, nil, err
	}
	host := plugin.NewHost("local", log)
	cleanup := func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := host.Close(closeCtx); err != nil {
			log.Error("close model plugins", "err", err)
		}
	}
	route, providers, err := plugin.ModelRoutes(ctx, host, specs)
	if err != nil {
		cleanup()
		return gateway.RoutePolicy{}, nil, nil, err
	}
	return route, providers, cleanup, nil
}

func NewEvalGateway(ctx context.Context, log *slog.Logger) (*gateway.Gateway, bool, func(), error) {
	route, providers, cleanup, err := configuredRoutes(ctx, log)
	if err != nil {
		return nil, false, nil, err
	}
	return gateway.New(route.Pinned(), gateway.NewMemLedger(), gateway.NewMemArtifacts(), gateway.Admission{}, log, providers...), len(route.Endpoints) > 0, cleanup, nil
}
