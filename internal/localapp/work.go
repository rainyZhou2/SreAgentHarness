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
	"go-sre-harness/internal/security"
	securitywire "go-sre-harness/internal/security/wire"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/workengine"
)

type localWork struct {
	engine    *workengine.Engine
	store     *cpsql.Store
	broker    *notify.Local
	publisher *scheduler.Publisher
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

func checkLocalLayout(dir string) error {
	path, custom := controlPath(dir)
	if custom {
		return errors.New("HARNESS_CONTROLPLANE_DB is only supported for offline migration. For separate databases run harness local merge -out NEW_DIR, then unset HARNESS_CONTROLPLANE_DB")
	}
	if _, err := os.Lstat(path); err == nil {
		return errors.New("separate controlplane.db detected. Stop clients, verify a backup and run harness local merge -out NEW_DIR before starting from the merged directory")
	} else if !os.IsNotExist(err) {
		return err
	}
	return nil
}

type localControl struct {
	store    *cpsql.Store
	security *securitywire.Runtime
}

func openLocalControl(ctx context.Context, kernel *localstore.Store, local LocalFile, mode security.Mode, pol policy.Gate, metrics *obs.Metrics) (*localControl, error) {
	store, err := cpsql.OpenSharedSQLite(ctx, kernel.SQLite())
	if err != nil {
		return nil, err
	}
	store.Kernel = kernel
	runtime, err := securitywire.New(store, cpsql.NewSecurityRecorder(store), kernel, local.Security, mode, metrics.Reg)
	if err != nil {
		return nil, err
	}
	if err = runtime.SetPolicyGate(pol); err != nil {
		return nil, err
	}
	if err = kernel.SetCommitGuard(cpsql.SQLiteCommitGuard{Store: store, Service: runtime.Service}); err != nil {
		return nil, err
	}
	return &localControl{store: store, security: runtime}, nil
}

func buildLocalWork(ctx context.Context, cfg Config, local LocalFile, server *api.Server, pol policy.Gate,
	metrics *obs.Metrics, embedder memory.Embedder, control *localControl) (*localWork, error) {
	flags := workengine.FlagsFromEnv(os.Getenv)
	kernel, ok := server.Store.(*localstore.Store)
	if !ok || control == nil || kernel.SQLite() != control.store.DB() {
		return nil, errors.New("local kernel and control plane must share SQLite")
	}
	store := control.store
	activate := kernel.AuthorizedActivation(store.CheckSharedActivation)
	host := plugin.NewHost("local", cfg.Log)
	host.Security = control.security.Service
	host.Provide("inventory", store.Inventory())
	exts, err := plugin.BuildAll(ctx, plugin.WorkExt, host, local.WorkExtensions)
	if err != nil {
		return nil, err
	}
	broker := notify.NewLocal(1024)
	broker.RegisterMetrics(metrics.Reg)
	eng, err := workengine.New(workengine.Options{Store: store, SharedActivation: activate, Server: server, Policy: pol, Extensions: exts,
		Config: local.Work, Flags: flags, Metrics: metrics.Reg, Log: cfg.Log, Owner: workengine.Owner("local"), Embedder: embedder,
		WorkBroker: broker, ActionSecurity: control.security.Service,
		Deployment: workengine.Deployment{AuthMode: "token", StoreKind: "sqlite", PolicyCustom: local.Policy != nil, SecurityEnforced: control.security.Service.Mode == security.ModeEnforce}})
	if err != nil {
		return nil, err
	}
	server.Extend(eng.API)
	cfg.Log.Info("work engine enabled", "db", cfg.DBPath, "security_mode", control.security.Service.Mode)
	publisher := &scheduler.Publisher{Store: store, Broker: broker, Log: cfg.Log.With("component", "work_outbox")}
	return &localWork{engine: eng, store: store, broker: broker, publisher: publisher}, nil
}
