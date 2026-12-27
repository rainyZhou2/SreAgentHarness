package localapp

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sync/errgroup"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/memory"
	"go-sre-harness/internal/notify"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/scheduler"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workengine"
)

type localWork struct {
	release   func()
	flags     workengine.Flags
	engine    *workengine.Engine
	store     *cpsql.Store
	broker    *notify.Local
	publisher *scheduler.Publisher
}

func (w *localWork) close() {
	_ = w.store.Close()
	if w.release != nil {
		w.release()
	}
}

func (w *localWork) run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return w.engine.Run(ctx) })
	g.Go(func() error { return w.publisher.Run(ctx) })
	return g.Wait()
}

func controlPath(dir string) (string, bool) {
	if path := os.Getenv("HARNESS_CONTROLPLANE_DB"); path != "" {
		return path, true
	}
	return filepath.Join(dir, "controlplane.db"), false
}

func buildLocalWork(ctx context.Context, cfg Config, local LocalFile, server *api.Server, pol policy.Gate,
	metrics *obs.Metrics, embedder memory.Embedder) (*localWork, error) {
	flags := workengine.FlagsFromEnv(os.Getenv)
	if !flags.Engine {
		return nil, nil
	}
	kernel, ok := server.Store.(*localstore.Store)
	if !ok {
		return nil, errors.New("local kernel required")
	}
	path, custom := controlPath(cfg.DataDir)
	_, statErr := os.Stat(path)
	if statErr != nil && !os.IsNotExist(statErr) {
		return nil, statErr
	}
	embedded, err := hasEmbeddedControl(ctx, kernel.SQLite())
	if err != nil {
		return nil, err
	}
	var release func()
	var store *cpsql.Store
	var activate func(context.Context, work.RunActivation) error
	if custom || statErr == nil {
		if embedded {
			return nil, errors.New("conflicting embedded and separate control plane databases")
		}
		if cfg.DBPath != "" && filepath.Clean(path) == filepath.Clean(cfg.DBPath) {
			return nil, errors.New("remove HARNESS_CONTROLPLANE_DB to share harness.db")
		}
		release, err = lockFile(path + ".lock")
		if err != nil {
			return nil, err
		}
		store, err = cpsql.OpenSQLiteWithLimits(path, local.limits())
		if err != nil {
			release()
			return nil, err
		}
	} else {
		path = cfg.DBPath
		store, err = cpsql.OpenSharedSQLite(ctx, kernel.SQLite())
		if err == nil {
			activate = kernel.AuthorizedActivation(store.CheckSharedActivation)
		}
	}
	if err != nil {
		return nil, err
	}
	localEngine := &localWork{release: release, store: store, flags: flags}
	store.Kernel = kernel
	exts, err := plugin.BuildAll(ctx, plugin.WorkExt, plugin.NewHost("local", cfg.Log), local.WorkExtensions)
	if err != nil {
		localEngine.close()
		return nil, err
	}
	broker := notify.NewLocal(1024)
	broker.RegisterMetrics(metrics.Reg)
	eng, err := workengine.New(workengine.Options{Store: store, SharedActivation: activate, Server: server, Policy: pol, Extensions: exts,
		Config: local.Work, Flags: flags, Metrics: metrics.Reg, Log: cfg.Log, Owner: workengine.Owner("local"), Embedder: embedder,
		WorkBroker: broker})
	if err != nil {
		localEngine.close()
		return nil, err
	}
	server.Extend(eng.API)
	cfg.Log.Info("work engine enabled", "db", path)
	publisher := &scheduler.Publisher{Store: store, Broker: broker, Log: cfg.Log.With("component", "work_outbox")}
	localEngine.engine, localEngine.broker, localEngine.publisher = eng, broker, publisher
	return localEngine, nil
}
