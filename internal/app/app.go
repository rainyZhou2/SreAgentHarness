// Package app bootstraps the harness: the non-pluggable kernel (state store,
// outbox publisher, reconciler, worker pool, API core) plus every plugin the
// configuration enables. Built-in plugins are compiled in by importing
// go-sre-harness/plugins/all; custom binaries add their own packages.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/envctx"
	"go-sre-harness/internal/eval"
	"go-sre-harness/internal/eventsink"
	"go-sre-harness/internal/extensions"
	gw "go-sre-harness/internal/gateway"
	"go-sre-harness/internal/governance"
	"go-sre-harness/internal/graph"
	"go-sre-harness/internal/kernel"
	"go-sre-harness/internal/memory"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/planner"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/profile"
	"go-sre-harness/internal/reasoning"
	"go-sre-harness/internal/rollbackguard"
	"go-sre-harness/internal/runsearch"
	"go-sre-harness/internal/sandbox"
	"go-sre-harness/internal/scheduler"
	"go-sre-harness/internal/security"
	"go-sre-harness/internal/securityapi"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/pg"
	"go-sre-harness/internal/stream"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/tools/artifactq"
	"go-sre-harness/internal/tools/memsearch"
	runsearchtool "go-sre-harness/internal/tools/runsearch"
	"go-sre-harness/internal/tools/sandboxexec"
	"go-sre-harness/internal/trigger"
	"go-sre-harness/internal/verify"
	"go-sre-harness/internal/workengine"
	"go-sre-harness/migrations"
)

var _ kernel.StateStore = (*pg.Store)(nil)
var _ api.Store = (*pg.Store)(nil)
var _ scheduler.OutboxStore = (*pg.Store)(nil)
var _ scheduler.ReconcileStore = (*pg.Store)(nil)

// Version is the build version, set at release time with
// -ldflags "-X go-sre-harness/internal/app.Version=v1.2.3".
var Version = "dev"

// Main is the command-line entry point:
//
//	harness migrate [--adopt-baseline]   apply database migrations
//	harness local                single-user local mode: SQLite, no PostgreSQL or config needed
//	harness memory               view and edit your personal memory
//	harness chat                 interactive chat with inline approvals (CLI client)
//	harness all                  API + scheduler + worker in one process
//	harness api|worker|scheduler run a single role
//	harness plugins              list compiled-in plugins and extension points
//	harness hash-token <token>   print the SHA-256 for a static token file
//	harness validate-config      check configuration and the deployment gate (connects to nothing)
//	harness doctor               check database, migrations, artifacts, sources, events, actions
//	harness release-gate         compare two launch attestations
func Main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	mode := "all"
	if len(os.Args) > 1 {
		mode = os.Args[1]
	}
	switch mode {
	case "compensation-retire":
		if len(os.Args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: harness compensation-retire")
			os.Exit(2)
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := rollbackguard.Run(ctx, os.Getenv, log); err != nil {
			log.Error("compensation retirement failed", "err", err)
			os.Exit(1)
		}
		return
	case "hash-token":
		if len(os.Args) != 3 {
			fmt.Fprintln(os.Stderr, "usage: harness hash-token <token>")
			os.Exit(2)
		}
		fmt.Println(auth.HashToken(os.Args[2]))
		return
	case "version", "--version", "-version":
		fmt.Printf("harness %s (%s)\n", Version, buildRevision())
		return
	case "plugins":
		for _, k := range plugin.Kinds() {
			fmt.Printf("%s (multi=%v): %s\n", k.Name, k.Multi, k.Doc)
			for _, p := range plugin.Registered() {
				if p.Kind == k.Name {
					fmt.Printf("    %-16s %s\n", p.Name, p.Description)
				}
			}
		}
		return
	case "local":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		code := RunLocal(ctx, os.Args[2:], os.Getenv, os.Stdout, os.Stderr, log)
		stop()
		os.Exit(code)
	case "chat":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		code := RunChat(ctx, os.Args[2:], os.Getenv, os.Stdin, os.Stdout, os.Stderr)
		stop()
		os.Exit(code)
	case "compact-eval":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		code := RunCompactEval(ctx, os.Args[2:], os.Stdout, os.Stderr)
		stop()
		os.Exit(code)
	case "memory":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		code := RunMemory(ctx, os.Args[2:], os.Getenv, os.Stdout, os.Stderr)
		stop()
		os.Exit(code)
	case "work-bench":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		code := WorkBench(ctx, os.Args[2:], os.Getenv, os.Stdout, os.Stderr)
		stop()
		os.Exit(code)
	case "validate-config", "doctor", "release-gate":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		code := Govern(ctx, mode, os.Args[2:], os.Getenv, os.Stdout, os.Stderr)
		stop()
		os.Exit(code)
	case "migrate":
		if len(os.Args) == 3 && os.Args[2] == "--adopt-baseline" {
			mode = "adopt-baseline"
		} else if len(os.Args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: harness migrate [--adopt-baseline]")
			os.Exit(2)
		}
	case "all", "api", "worker", "scheduler":
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q (local|chat|memory|compact-eval|version|migrate|all|api|worker|scheduler|plugins|hash-token|work-bench|validate-config|doctor|release-gate|compensation-retire)\n", mode)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := Run(ctx, mode, os.Getenv, log); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

// Run starts the harness in the given role.
func Run(ctx context.Context, mode string, getenv func(string) string, log *slog.Logger) error {
	e := Env(getenv)
	dbURL := e("HARNESS_DATABASE_URL")
	if dbURL == "" {
		return errors.New("HARNESS_DATABASE_URL is required")
	}
	db, err := databaseConfig(e)
	if err != nil {
		return err
	}
	pcfg, err := db.writer(dbURL)
	if err != nil {
		return err
	}
	if mode == "adopt-baseline" {
		pcfg.MaxConns, pcfg.MinConns, pcfg.MinIdleConns = 1, 0, 0
	}
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	if mode == "adopt-baseline" {
		if err := migrations.AdoptBaseline(ctx, pool); err != nil {
			return fmt.Errorf("adopt baseline: %w", err)
		}
		log.Info("database baseline verified and migrations applied")
		return nil
	}
	if mode == "migrate" || e.bool("HARNESS_AUTO_MIGRATE", true) {
		if err := migrations.Apply(ctx, pool); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
		if mode == "migrate" {
			log.Info("migrations applied")
			return nil
		}
	} else {
		v, err := migrations.Current(ctx, pool)
		if err != nil {
			return fmt.Errorf("check database schema: %w", err)
		}
		if v != workengine.ExpectedSchema() {
			return fmt.Errorf("database schema is %q, expected %q", v, workengine.ExpectedSchema())
		}
	}
	a, err := build(ctx, mode, e, pool, log, db)
	if err != nil {
		return err
	}
	return a.Run(ctx)
}

// App is an assembled harness process.
type App struct {
	Mode    string
	Host    *plugin.Host
	Store   *pg.Store
	Server  *api.Server
	Handler http.Handler
	Config  File

	env              Env
	log              *slog.Logger
	readyCheck       func(context.Context) error
	broker           plugin.MessageBroker
	worker           *kernel.Worker
	sinks            []*eventsink.Dispatcher
	metrics          *obs.Metrics
	securityListener plugin.Task

	triggerCfgs []trigger.Config
	triggers    *trigger.Service
	envGatherer *envctx.Gatherer
	// work is the control plane (nil unless HARNESS_WORK_ENGINE_ENABLED).
	work *workengine.Engine
}

// Build assembles the core and all enabled plugins without starting anything.
func Build(ctx context.Context, mode string, e Env, pool *pgxpool.Pool, log *slog.Logger) (a *App, err error) {
	db, err := databaseConfig(e)
	if err != nil {
		return nil, err
	}
	return build(ctx, mode, e, pool, log, db)
}

func build(ctx context.Context, mode string, e Env, pool *pgxpool.Pool, log *slog.Logger, db databaseSettings) (a *App, err error) {
	if pool == nil {
		return nil, errors.New("security requires a PostgreSQL pool")
	}
	cfgFile, err := loadConfig(e, e("HARNESS_CONFIG"))
	if err != nil {
		return nil, err
	}
	specs := cfgFile.Plugins
	securityModeValue, err := securityMode(e)
	if err != nil {
		return nil, err
	}

	metrics := obs.NewMetrics()
	collectPoolMetrics(metrics.Reg, pool)
	h := plugin.NewHost(mode, log)
	control := db.control(pool)
	h.OnClose(func(context.Context) error { return control.Close() })
	defer func() {
		if err != nil {
			cctx, c := context.WithTimeout(context.Background(), 5*time.Second)
			defer c()
			err = errors.Join(err, h.Close(cctx))
		}
	}()
	securityRuntime, err := buildSecurity(pool, control, cfgFile.Security, securityModeValue, metrics.Reg)
	if err != nil {
		return nil, err
	}
	cfg := pg.DefaultConfig()
	cfg.MaxStepsPerRun = e.int("HARNESS_MAX_STEPS_PER_RUN", cfg.MaxStepsPerRun)
	cfg.ApprovalTTL = e.dur("HARNESS_APPROVAL_TTL", cfg.ApprovalTTL)
	cfg.MemoryRetrieval = e.bool("HARNESS_MEMORY_RETRIEVAL", true) && len(specs["memory_retriever"].Enabled()) > 0
	cfg.MaxRunningPerTenant = db.maxRunning
	cfg.RequireDistinctApprover = e.bool("HARNESS_REQUIRE_DISTINCT_APPROVER", false)
	cfg.LockTimeout = db.lock
	cfg.StatementTimeout = db.statement
	cfg.TxRetries = db.retries
	if securityModeValue == security.ModeEnforce {
		cfg.CommitGuard = pg.NewSecurityCommitGuard(securityRuntime.Service)
	}
	store := pg.New(pool, cfg)
	metrics.Reg.Collect("harness_runs", "Non-terminal runs by status.", func(ctx context.Context, emit func(string, map[string]string, float64)) {
		if m, err := store.RunsByStatus(ctx); err == nil {
			for st, n := range m {
				emit("harness_runs", map[string]string{"status": st}, float64(n))
			}
		}
		if n, err := store.OutboxBacklog(ctx); err == nil {
			emit("harness_outbox_backlog", nil, float64(n))
		}
	})

	h.CoreVersion = Version
	h.Store, h.Metrics, h.Settings = store, metrics, cfgFile.Settings
	h.MemoryAuthority = control
	h.Security = securityRuntime.Service
	h.HTTPAddr = e.str("HARNESS_HTTP_ADDR", "127.0.0.1:8080")
	listener := securityRuntime.listener()
	listener.Log = log.With("component", "security_revocations")
	a = &App{Mode: mode, Host: h, Store: store, Config: cfgFile, env: e, log: log, metrics: metrics, securityListener: listener}
	a.readyCheck = pool.Ping

	// telemetry
	exporters, err := plugin.BuildAll(ctx, plugin.Telemetry, h, specs["telemetry"])
	if err != nil {
		return nil, err
	}
	observers := multiObserver{metrics}
	for _, x := range exporters {
		if o, ok := x.(kernel.Observer); ok {
			observers = append(observers, o)
		}
	}
	// artifact store
	if h.Artifacts, err = plugin.BuildOne(ctx, plugin.ArtifactStore, h, specs["artifact_store"]); err != nil {
		return nil, err
	}
	if securityModeValue != security.ModeLegacy {
		h.Artifacts = artifact.WithSecurity(h.Artifacts, h.Security)
	}
	// network policy for everything that dials tenant-controlled URLs
	allowNets, err := extensions.ParseNetworks(e.str("HARNESS_EXTENSIONS_ALLOW_NETWORKS", ""))
	if err != nil {
		return nil, fmt.Errorf("HARNESS_EXTENSIONS_ALLOW_NETWORKS: %w", err)
	}
	h.Network = extensions.NetPolicy{Allow: allowNets}
	// tools
	h.Tools = tools.NewRegistry()
	if securityModeValue != security.ModeLegacy {
		h.Tools.SetSecurity(h.Security, e.str("HARNESS_ENVIRONMENT", e("HARNESS_DEPLOYMENT_TIER")))
	}
	sources, err := plugin.BuildAll(ctx, plugin.Tools, h, specs["tools"])
	if err != nil {
		return nil, err
	}
	for _, src := range sources {
		ts, err := src.Tools(ctx)
		if err != nil {
			return nil, err
		}
		for _, t := range ts {
			if _, dup := h.Tools.Lookup(t.Descriptor().Name); dup {
				return nil, fmt.Errorf("tool %q is provided by more than one tool plugin", t.Descriptor().Name)
			}
			h.Tools.Register(t)
		}
	}
	// framework tools: reading offloaded tool results
	if _, dup := h.Tools.Lookup(artifactq.Name); dup {
		return nil, fmt.Errorf("tool %q is reserved for the harness", artifactq.Name)
	}
	h.Tools.Register(artifactq.New(h.Artifacts))
	if _, dup := h.Tools.Lookup(verify.ReviewToolName); dup {
		return nil, fmt.Errorf("tool %q is reserved for the harness", verify.ReviewToolName)
	}
	h.Tools.Register(verify.ReviewTool{})
	if _, dup := h.Tools.Lookup(kernel.BatchToolName); dup {
		return nil, fmt.Errorf("tool %q is reserved for the harness", kernel.BatchToolName)
	}
	h.Tools.Register(kernel.BatchTool{})
	if _, dup := h.Tools.Lookup(kernel.LoadToolsName); dup {
		return nil, fmt.Errorf("tool %q is reserved for the harness", kernel.LoadToolsName)
	}
	h.Tools.Register(kernel.LoadToolsTool{Registry: h.Tools})
	// sandbox: isolated per-run execution (optional)
	sbx, err := optionalOne(ctx, plugin.Sandbox, h, specs["sandbox"])
	if err != nil {
		return nil, err
	}
	if sbx != nil {
		if securityModeValue != security.ModeLegacy {
			sbx = sandbox.WithSecurity(sbx, h.Security, e.str("HARNESS_ENVIRONMENT", e("HARNESS_DEPLOYMENT_TIER")))
		}
		if _, dup := h.Tools.Lookup(sandboxexec.Name); dup {
			return nil, fmt.Errorf("tool %q is reserved for the harness", sandboxexec.Name)
		}
		h.Tools.Register(sandboxexec.Tool{Backend: sbx})
	}
	if err := applyToolOverlays(h.Tools, cfgFile.ToolOverlays, log); err != nil {
		return nil, err
	}
	// tenant extensions: MCP servers, HTTP tools and skills managed through
	// /api/extensions are loaded per tenant and overlay the global registry.
	h.Extensions = &extensions.Runtime{Store: store, Log: log.With("component", "extensions"),
		Options: extensions.Options{AllowStdio: e.bool("HARNESS_MCP_ALLOW_STDIO", false),
			Network: h.Network},
		Interval: e.dur("HARNESS_EXTENSIONS_SYNC_INTERVAL", 5*time.Second)}
	h.Tools.SetTenantSource(h.Extensions)
	// profiles
	profiles, err := registerProfiles(ctx, h, specs["profile_source"])
	if err != nil {
		return nil, err
	}
	autoProfileID := e.str("HARNESS_AUTO_PROFILE", h.Settings.DefaultProfile)
	autoProfileVersion := e.int64("HARNESS_AUTO_PROFILE_VERSION", 10)
	autoFound := false
	for _, p := range profiles {
		if p.ID == autoProfileID && p.Version == autoProfileVersion {
			autoFound = true
			break
		}
	}
	if !autoFound {
		log.Warn("auto profile is not registered; falling back to the default profile",
			"profile", autoProfileID, "version", autoProfileVersion)
		autoProfileID, autoProfileVersion = h.Settings.DefaultProfile, h.Settings.DefaultProfileVersion
	}
	// policy
	if h.Policy, err = plugin.BuildOne(ctx, plugin.Policy, h, specs["policy"]); err != nil {
		return nil, err
	}
	h.Policy = policyGuard(h.Policy)
	securityRuntime.setPolicyGate(h.Policy)
	// streaming and broker
	if h.Deltas, err = plugin.BuildOne(ctx, plugin.StreamBus, h, specs["stream_bus"]); err != nil {
		return nil, err
	}
	if mode == "all" || mode == "worker" || mode == "scheduler" {
		if a.broker, err = plugin.BuildOne(ctx, plugin.Broker, h, specs["broker"]); err != nil {
			return nil, err
		}
	}
	if mode == "all" || mode == "api" || mode == "scheduler" {
		if h.Events, err = optionalOne(ctx, plugin.EventBus, h, specs["event_bus"]); err != nil {
			return nil, err
		}
	}
	// routing score
	scorer, err := optionalOne(ctx, plugin.RoutePolicy, h, specs["route_policy"])
	if err != nil {
		return nil, err
	}
	breakers := gw.NewBreakers(orInt(cfgFile.Models.CircuitFailureThreshold, 3), orDur(cfgFile.Models.CircuitCooldown.D(), 30*time.Second))
	// models
	backends, err := plugin.BuildAll(ctx, plugin.ModelProvider, h, specs["model_provider"])
	if err != nil {
		return nil, err
	}
	var parts []gw.PolicyPart
	var providers []gw.Provider
	for _, b := range backends {
		parts = append(parts, gw.PolicyPart{Endpoints: b.Endpoints, Aliases: b.Aliases})
		providers = append(providers, b.Provider)
	}
	route, err := gw.ComposePolicy("default", parts...)
	if err != nil {
		return nil, err
	}
	if len(route.Aliases[h.Settings.ModelAlias]) == 0 {
		log.Warn("default model alias has no endpoints", "alias", h.Settings.ModelAlias)
	}
	h.Gateway = gw.New(route, store, h.Artifacts, gw.Admission{DailyBudgetMicros: int64(cfgFile.Models.DailyBudgetUSD * 1e6),
		MaxInflightPerTenant: cfgFile.Models.MaxInflightPerTenant}, log, providers...)
	h.Gateway.SetBreakers(breakers)
	// Calls that belong to no run (playbook induction) use the same routes
	// with an in-memory ledger: they cannot be lease-fenced.
	h.OfflineGateway = gw.New(route, gw.NewMemLedger(), h.Artifacts, gw.Admission{}, log, providers...)
	if securityModeValue != security.ModeLegacy {
		h.Gateway.SetSecurity(h.Security)
		h.OfflineGateway.SetSecurity(h.Security)
	}
	if scorer != nil {
		h.Gateway.SetScorer(scorer)
	}
	log.Info("model gateway", "alias", h.Settings.ModelAlias, "endpoints", route.Aliases[h.Settings.ModelAlias])
	// Tenant-configured models join the gateway as an overlay; the first
	// sync loads them (and tenant tools) before any run is claimed.
	h.Extensions.Models = h.Gateway
	{
		sctx, c := context.WithTimeout(ctx, 20*time.Second)
		if err := h.Extensions.Sync(sctx); err != nil {
			log.Warn("initial extensions sync", "err", err)
		}
		c()
	}
	// memory
	if h.Embedder, err = plugin.BuildOne(ctx, plugin.Embedder, h, specs["embedder"]); err != nil {
		return nil, err
	}
	var retriever kernel.MemoryRetriever
	if len(specs["memory_retriever"].Enabled()) > 0 {
		if retriever, err = plugin.BuildOne(ctx, plugin.MemoryRetriever, h, specs["memory_retriever"]); err != nil {
			return nil, err
		}
	}
	if r, ok := retriever.(*memory.Retriever); ok {
		r.Env = func(ctx context.Context, tenantID, runID string) (memory.Env, bool) {
			if a == nil || a.work == nil {
				return memory.Env{}, false
			}
			return a.work.MemoryEnv(ctx, tenantID, runID)
		}
		var search memsearch.Searcher = r
		if securityModeValue != security.ModeLegacy {
			secured := memory.WithSecurityRetriever(r, h.Security)
			retriever = secured
			search = secured
		}
		if _, dup := h.Tools.Lookup(memsearch.Name); dup {
			return nil, fmt.Errorf("tool %q is reserved for the harness", memsearch.Name)
		}
		h.Tools.Register(memsearch.Tool{Retriever: search})
	}
	// Past-run search: the transcript layer behind memory. It reads finished
	// runs through the same store and artifacts, scoped to what the calling
	// user may see.
	if _, dup := h.Tools.Lookup(runsearchtool.Name); dup {
		return nil, fmt.Errorf("tool %q is reserved for the harness", runsearchtool.Name)
	}
	h.Tools.Register(runsearchtool.Tool{Search: &runsearch.Searcher{Runs: store, Artifacts: h.Artifacts}, Runs: store})
	// context assembly and compaction
	assembler, err := optionalOne(ctx, plugin.ContextAssembler, h, specs["context_assembler"])
	if err != nil {
		return nil, err
	}
	compactor, err := optionalOne(ctx, plugin.Compactor, h, specs["compactor"])
	if err != nil {
		return nil, err
	}
	// environment context: facts pinned per run
	ctxProviders, err := plugin.BuildAll(ctx, plugin.ContextProvider, h, specs["context_provider"])
	if err != nil {
		return nil, err
	}
	var gatherer kernel.ContextGatherer
	// With the work engine, the World joins the gatherer (buildWork), so it
	// exists even without configured providers.
	if len(ctxProviders) > 0 || workengine.FlagsFromEnv(e).Engine {
		a.envGatherer = &envctx.Gatherer{Providers: ctxProviders,
			Timeout:  e.dur("HARNESS_CONTEXT_PROVIDER_TIMEOUT", 5*time.Second),
			MaxFacts: e.int("HARNESS_CONTEXT_MAX_FACTS", 30),
			Log:      log.With("component", "envctx")}
		gatherer = a.envGatherer
	}
	// strategies
	strategies := map[string]plugin.StrategyBuilder{}
	for _, s := range specs["strategy"].Enabled() {
		b, err := plugin.Build(ctx, plugin.Strategy, h, s)
		if err != nil {
			return nil, err
		}
		id := s.Instance
		if id == "" {
			id = s.Name
		}
		strategies[id] = b
	}
	sel := &strategySelector{builders: strategies, cfg: cfgFile.Strategy,
		live: plugin.StrategyRuntime{Gateway: h.Gateway, Context: assembler, Artifacts: h.Artifacts, Settings: h.Settings,
			Deltas: &stream.Recorder{Bus: h.Deltas, Store: store, Artifacts: h.Artifacts, Log: log}}}
	defaultStrategy, err := sel.build(sel.live, profile.Spec{})
	if err != nil {
		return nil, fmt.Errorf("default strategy: %w", err)
	}
	// evaluation
	grader, err := plugin.BuildOne(ctx, plugin.Grader, h, specs["grader"])
	if err != nil {
		return nil, err
	}
	h.Eval = &eval.Service{Store: store, Artifacts: h.Artifacts, ReplayArtifacts: artifact.NewMemory(), Registry: h.Tools, Grader: grader, Log: log,
		Factory: func(spec profile.Spec) (cognitive.Strategy, error) {
			g := gw.New(route, gw.NewMemLedger(), h.Artifacts, gw.Admission{}, log, providers...)
			if securityModeValue != security.ModeLegacy {
				g.SetSecurity(h.Security)
			}
			rt := plugin.StrategyRuntime{Gateway: g, Artifacts: h.Artifacts, Settings: h.Settings}
			return sel.build(rt, spec)
		}}

	for _, d := range profiles {
		if _, err := sel.build(sel.live, d.spec); err != nil {
			log.Warn("profile strategy is not available", "profile", d.ID, "version", d.Version, "tenant", d.Tenant, "err", err)
		}
	}

	// event sinks (scheduler role)
	if mode == "all" || mode == "scheduler" {
		if a.sinks, err = buildEventSinks(ctx, h, specs["event_sink"], metrics); err != nil {
			return nil, err
		}
	}
	rules := &profile.RulesFor{Loader: store}

	// jobs (scheduler role); their Run methods are started by the host
	if mode == "all" || mode == "scheduler" {
		if _, err := plugin.BuildAll(ctx, plugin.Job, h, specs["job"]); err != nil {
			return nil, err
		}
	}
	// graph projection: capability map for prompts and the read-only API
	graphSvc := &graph.Service{Store: store, Tools: h.Tools, Extensions: h.Extensions,
		Log: log.With("component", "graph")}
	// planner: auto runs decide between ReAct and a generated flow
	router, err := planner.NewRouter(
		planner.ParsePatterns(e("HARNESS_PLANNER_REACT_PATTERNS"), planner.DefaultReactPatterns),
		planner.ParsePatterns(e("HARNESS_PLANNER_FLOW_PATTERNS"), planner.DefaultFlowPatterns))
	if err != nil {
		return nil, err
	}
	if router, err = router.WithClassifier(e("HARNESS_PLANNER_ROUTER_EXAMPLES")); err != nil {
		return nil, err
	}
	fallbacks, err := planner.ParseFallbacks(e("HARNESS_PLANNER_FALLBACKS"))
	if err != nil {
		return nil, err
	}
	var planCache planner.PlanCache
	if ttl := e.dur("HARNESS_PLANNER_CACHE_TTL", 10*time.Minute); ttl > 0 {
		planCache = planner.NewMemoryCache(ttl, e.int("HARNESS_PLANNER_CACHE_SIZE", 512))
	}
	plannerSvc := &planner.Service{
		Gateway: h.Gateway, Artifacts: h.Artifacts, Profiles: store,
		Log: log.With("component", "planner"), Observer: metrics,
		Config: planner.Config{
			ModelAlias:          e.str("HARNESS_PLANNER_MODEL_ALIAS", h.Settings.ModelAlias),
			Effort:              e.str("HARNESS_PLANNER_EFFORT", h.Settings.ModelEffort),
			MaxRepairs:          e.int("HARNESS_PLANNER_MAX_REPAIRS", 2),
			MaxNodes:            e.int("HARNESS_PLANNER_MAX_NODES", 20),
			MaxOutputTokens:     e.int64("HARNESS_PLANNER_MAX_OUTPUT_TOKENS", 8000),
			MaxChildren:         e.int("HARNESS_PLANNER_MAX_CHILDREN", 8),
			MaxTotalRuns:        e.int("HARNESS_PLANNER_MAX_TOTAL_RUNS", 32),
			MaxDepth:            e.int("HARNESS_PLANNER_MAX_DEPTH", 3),
			MaxIterations:       e.int("HARNESS_PLANNER_MAX_ITERATIONS", 10),
			MaxModelCalls:       e.int("HARNESS_PLANNER_MAX_MODEL_CALLS", 40),
			MaxEstimatedTokens:  e.int64("HARNESS_PLANNER_MAX_ESTIMATED_TOKENS", 400000),
			ApprovalMode:        e.str("HARNESS_PLAN_APPROVAL", "auto"),
			ApprovalApprovers:   e.int("HARNESS_PLAN_APPROVERS", 1),
			FallbackProfileID:   e.str("HARNESS_PLANNER_FALLBACK_PROFILE", h.Settings.DefaultProfile),
			FallbackVersion:     e.int64("HARNESS_PLANNER_FALLBACK_VERSION", 8),
			FallbackReact:       e.bool("HARNESS_PLANNER_FALLBACK_REACT", true),
			Router:              router,
			ModelLadder:         planner.ParseLadder(e("HARNESS_PLANNER_MODEL_LADDER")),
			Fallbacks:           fallbacks,
			TypicalOutputTokens: e.int64("HARNESS_PLANNER_TYPICAL_OUTPUT_TOKENS", 0),
			Cache:               planCache,
			DisableAutoPin:      !e.bool("HARNESS_PLANNER_AUTO_PIN", true),
			DisableSimulation:   !e.bool("HARNESS_PLANNER_DRY_RUN", true),
		},
	}
	// Plan exemplars come from the memory retriever when the plugin provides
	// them (the built-in memory.Retriever does).
	var planMemory kernel.PlanMemorySource
	if pm, ok := retriever.(kernel.PlanMemorySource); ok {
		planMemory = pm
	}
	// Independent verification of conclusions: the rule layer always runs;
	// a model judge joins when an alias is configured.
	var verifier *verify.Verifier
	if e.bool("HARNESS_REASONING_VERIFY", true) {
		verifier = &verify.Verifier{MemoryIsEvidence: e.bool("HARNESS_VERIFIER_MEMORY_IS_EVIDENCE", false)}
		if alias := e("HARNESS_VERIFIER_MODEL_ALIAS"); alias != "" {
			verifier.Judge = &verify.ModelJudge{Gateway: h.Gateway, Alias: alias, Effort: e("HARNESS_VERIFIER_EFFORT")}
		}
	}
	var calibration kernel.CalibrationSource
	if e.bool("HARNESS_REASONING_CALIBRATION", true) {
		calibration = &reasoning.CalibrationService{Store: store, MinN: e.int("HARNESS_CALIBRATION_MIN_FORECASTS", 0)}
	}
	// worker
	if mode == "all" || mode == "worker" {
		hostname, _ := os.Hostname()
		a.worker = kernel.NewWorker(kernel.Config{
			ID:                  e.str("HARNESS_WORKER_ID", fmt.Sprintf("%s-%d", hostname, os.Getpid())),
			ActionOnlyWrites:    workengine.FlagsFromEnv(e).Tier == governance.TierProduction,
			LeaseTTL:            e.dur("HARNESS_LEASE_TTL", 45*time.Second),
			StepTimeout:         e.dur("HARNESS_STEP_TIMEOUT", 2*time.Minute),
			CommitRetryBudget:   e.dur("HARNESS_COMMIT_RETRY_BUDGET", 0),
			LeaseSafetyMargin:   e.dur("HARNESS_LEASE_SAFETY_MARGIN", 0),
			Checkpoints:         e.bool("HARNESS_CHECKPOINTS", true),
			Memory:              retriever,
			PlanMemory:          planMemory,
			Verifier:            verifier,
			MaxBacktracks:       e.int("HARNESS_REASONING_MAX_BACKTRACKS", kernel.DefaultMaxBacktracks),
			VerifyTimeout:       e.dur("HARNESS_VERIFIER_TIMEOUT", time.Minute),
			ConclusionSamples:   e.int("HARNESS_REASONING_SAMPLES", 1),
			RunMaxCostUSD:       e.float("HARNESS_RUN_MAX_COST_USD", 0),
			RunMaxTokens:        e.int64("HARNESS_RUN_MAX_TOKENS", 0),
			MaxRepeats:          e.int("HARNESS_LOOP_MAX_REPEATS", 0),
			StallSteps:          e.int("HARNESS_LOOP_STALL_STEPS", 0),
			MaxParallelTools:    e.int("HARNESS_MAX_PARALLEL_TOOLS", 0),
			ArtifactCacheBytes:  e.int64("HARNESS_ARTIFACT_CACHE_BYTES", 0),
			ToolTopK:            e.int("HARNESS_TOOL_TOP_K", 0),
			CompactTokens:       e.int("HARNESS_COMPACT_TOKENS", 0),
			ShortTermMessages:   e.int("HARNESS_SHORT_TERM_MESSAGES", 0),
			RoutineModelAlias:   e.str("HARNESS_MODEL_ROUTINE_ALIAS", ""),
			EscalatedModelAlias: e.str("HARNESS_MODEL_ESCALATED_ALIAS", ""),
			SpeculativeTools:    e.bool("HARNESS_SPECULATIVE_TOOLS", false),
			MinAgreement:        e.float("HARNESS_REASONING_MIN_AGREEMENT", 0.6),
			Calibration:         calibration,
			Compactor:           compactor,
			Rules:               rules,
			Skills:              h.Extensions,
			ToolToggles:         store,
			CapabilityMap:       graphSvc,
			Planner:             plannerSvc,
			PlanApprovers:       e.int("HARNESS_PLAN_APPROVERS", 1),
			PlanApprovalMode:    e.str("HARNESS_PLAN_APPROVAL", "auto"),
			PlanMaxReplans:      e.int("HARNESS_PLAN_MAX_REPLANS", kernel.DefaultPlanMaxReplans),
			Strategies:          &profile.Resolver{Loader: store, Factory: sel.liveFactory()},
			Observer:            observers,
			Context:             gatherer,
			OutputOffloadBytes:  e.int("HARNESS_OUTPUT_OFFLOAD_BYTES", kernel.DefaultOffloadBytes),
		}, store, h.Artifacts, defaultStrategy, h.Tools, h.Policy, log)
	}
	// triggers: webhooks are served by the API role, schedules fire in the
	// scheduler role; deduplication is shared through the store.
	if len(cfgFile.Triggers) > 0 && (mode == "all" || mode == "api" || mode == "scheduler") {
		a.triggerCfgs = cfgFile.Triggers
	}
	// API
	if mode == "all" || mode == "api" {
		streamMode := e.str("HARNESS_SSE_MODE", api.StreamPush)
		if h.Events == nil || (mode == "api" && !h.Events.Shared()) {
			if streamMode == api.StreamPush {
				log.Warn("event stream falls back to polling; configure a shared event_bus")
			}
			streamMode = api.StreamPoll
		}
		if mode == "all" && streamMode == api.StreamPush {
			hasRelay := false
			for _, s := range specs["job"].Enabled() {
				if s.Name == "event_relay" {
					hasRelay = true
				}
			}
			if !hasRelay {
				log.Warn("SSE push is enabled but the event_relay job is not configured; live events will not be published")
			}
		}
		authns, err := plugin.BuildAll(ctx, plugin.Authenticator, h, specs["authenticator"])
		if err != nil {
			return nil, err
		}
		if len(authns) == 0 {
			return nil, errors.New("no authenticator plugin is enabled")
		}
		srv := &api.Server{Store: store, Artifacts: h.Artifacts, DefaultProfile: h.Settings.DefaultProfile,
			DefaultVersion: h.Settings.DefaultProfileVersion,
			ReleaseVersion: Version, BuildRevision: buildRevision(),
			AutoProfileID: autoProfileID, AutoProfileVersion: autoProfileVersion, Log: log,
			Deltas: h.Deltas, BranchPolicy: domain.BranchPolicy(e.str("HARNESS_BRANCH_POLICY", string(domain.BranchQueue))),
			MaxPendingTurn: e.int("HARNESS_MAX_PENDING_TURNS", 8), Tools: h.Tools, Policy: h.Policy,
			Events: h.Events, StreamMode: streamMode, StreamTick: e.dur("HARNESS_SSE_TICK", 30*time.Second),
			PollInterval:   e.dur("HARNESS_SSE_POLL", 500*time.Millisecond),
			ResolveProfile: h.Eval.ResolveProfile, Rules: rules.Rules, Auth: &auth.Chain{Authenticators: authns, Roles: store},
			AuthConfig: authConfigFor(e),
			ReadyCheck: a.readyCheck,
			Audit:      store, Admin: store, Metrics: metrics, Plugins: func() any { return a.PluginReport() }}
		h.Server = srv
		exts, err := plugin.BuildAll(ctx, plugin.API, h, specs["api"])
		if err != nil {
			return nil, err
		}
		for _, x := range exts {
			srv.Extend(x)
		}
		srv.Extend(&securityapi.API{Revocations: securityRuntime.Revocations})
		if a.triggerCfgs != nil {
			if a.triggers, err = trigger.New(a.triggerCfgs, srv, store, log.With("component", "trigger")); err != nil {
				return nil, err
			}
			srv.Extend(&trigger.API{Service: a.triggers})
		}
		if err := a.buildWork(ctx, control, srv, specs); err != nil {
			return nil, err
		}
		active := h.Active()
		plugins := make([]graph.PluginInfo, 0, len(active))
		for _, p := range active {
			plugins = append(plugins, graph.PluginInfo{Kind: p.Kind, Name: p.Name, Instance: p.Instance})
		}
		graphSvc.Plugins = plugins
		srv.Graph = graphSvc
		a.Server, a.Handler = srv, srv.Handler()
	}
	if a.triggerCfgs != nil && a.triggers == nil {
		// scheduler-only role: schedules start runs through an API core
		// without listeners.
		srv := &api.Server{Store: store, Artifacts: h.Artifacts, DefaultProfile: h.Settings.DefaultProfile,
			DefaultVersion: h.Settings.DefaultProfileVersion, AutoProfileID: autoProfileID,
			AutoProfileVersion: autoProfileVersion, Log: log, Tools: h.Tools, Policy: h.Policy, Rules: rules.Rules,
			ResolveProfile: h.Eval.ResolveProfile}
		if a.triggers, err = trigger.New(a.triggerCfgs, srv, store, log.With("component", "trigger")); err != nil {
			return nil, err
		}
	}
	if a.work == nil && mode == "scheduler" {
		// scheduler-only role: the orchestrator starts runs through an API
		// core without listeners.
		srv := &api.Server{Store: store, Artifacts: h.Artifacts, DefaultProfile: h.Settings.DefaultProfile,
			DefaultVersion: h.Settings.DefaultProfileVersion, AutoProfileID: autoProfileID,
			AutoProfileVersion: autoProfileVersion, Log: log, Tools: h.Tools, Policy: h.Policy, Rules: rules.Rules,
			ResolveProfile: h.Eval.ResolveProfile, Audit: store}
		if err := a.buildWork(ctx, control, srv, specs); err != nil {
			return nil, err
		}
	}
	if securityRuntime.Service.Evaluator == nil {
		return nil, errors.New("security policy evaluator is not configured")
	}
	if err := validateSecurity(securityModeValue, security.Dependencies{
		Recorder: securityRuntime.Service.Recorder, FreshRevocations: securityRuntime.Service.FreshRevocations,
		ApprovalVerifier: securityRuntime.Service.Approvals, ToolsDecorated: h.Tools.SecurityEnabled(), CommitGuard: cfg.CommitGuard != nil,
	}); err != nil {
		return nil, err
	}
	log.Info("plugins active", "mode", mode, "security_mode", securityModeValue, "plugins", h.Active(), "tools", len(h.Tools.Descriptors()))
	return a, nil
}

// PluginReport describes extension points, compiled-in and active plugins.
type PluginReport struct {
	Kinds    []plugin.KindInfo `json:"kinds"`
	Compiled []plugin.Info     `json:"compiled"`
	Active   []plugin.Active   `json:"active"`
	Tools    []string          `json:"tools"`
}

func (a *App) PluginReport() PluginReport {
	r := PluginReport{Kinds: plugin.Kinds(), Compiled: plugin.Registered(), Active: a.Host.Active()}
	for _, d := range a.Host.Tools.Descriptors() {
		r.Tools = append(r.Tools, d.Name)
	}
	return r
}

// Run starts the core loops, plugin runners and listeners, and blocks until
// ctx is cancelled or one of them fails.
func (a *App) Run(ctx context.Context) error {
	defer func() {
		cctx, c := context.WithTimeout(context.Background(), 10*time.Second)
		defer c()
		if err := a.Host.Close(cctx); err != nil {
			a.log.Warn("plugin shutdown", "err", err)
		}
	}()
	if err := a.Host.Start(ctx); err != nil {
		return err
	}
	e, log, mode := a.env, a.log, a.Mode
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return a.Host.Wait(ctx) })
	if mode == "all" || mode == "scheduler" {
		g.Go(func() error { return (&scheduler.Publisher{Store: a.Store, Broker: a.broker, Log: log}).Run(ctx) })
		if a.work != nil {
			g.Go(func() error {
				return (&scheduler.Publisher{Store: a.work.Outbox, Broker: a.broker, Log: log.With("component", "work_outbox")}).Run(ctx)
			})
		}
		for _, d := range a.sinks {
			g.Go(func() error { return d.Run(ctx) })
		}
		if a.triggers != nil {
			g.Go(func() error { return a.triggers.RunSchedules(ctx) })
			g.Go(func() error { return purgeTriggerClaims(ctx, a.Store, log) })
		}
		g.Go(func() error {
			return (&scheduler.Reconciler{Store: a.Store, Interval: e.dur("HARNESS_RECONCILE_INTERVAL", 10*time.Second), Log: log}).Run(ctx)
		})
	}
	if a.work != nil && (mode == "all" || mode == "scheduler") {
		g.Go(func() error {
			if err := a.work.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				return fmt.Errorf("work engine: %w", err)
			}
			return nil
		})
	}
	if x := a.Host.Extensions; x != nil {
		g.Go(func() error {
			if err := x.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				return fmt.Errorf("extensions: %w", err)
			}
			return nil
		})
	}
	if a.securityListener != nil {
		g.Go(func() error {
			if err := a.securityListener.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				return fmt.Errorf("security revocations: %w", err)
			}
			return nil
		})
	}
	if a.worker != nil {
		p := kernel.NewPool(a.worker, e.int("HARNESS_WORKER_MAX_INFLIGHT", 90))
		g.Go(func() error {
			err := a.broker.Run(ctx, p.Handle)
			p.Wait()
			return err
		})
	}
	if a.Handler != nil {
		addr := a.Host.HTTPAddr
		httpSrv := &http.Server{Addr: addr, ReadHeaderTimeout: 10 * time.Second, Handler: a.Handler}
		g.Go(func() error {
			log.Info("http listening", "addr", addr)
			if err := httpSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			return nil
		})
		g.Go(func() error {
			<-ctx.Done()
			sctx, c := context.WithTimeout(context.Background(), 30*time.Second)
			defer c()
			return httpSrv.Shutdown(sctx)
		})
	} else if addr := e("HARNESS_METRICS_ADDR"); addr != "" {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", a.metrics.Reg.Handler())
		api.RegisterProbes(mux, a.readyCheck, log)
		msrv := &http.Server{Addr: addr, ReadHeaderTimeout: 5 * time.Second, Handler: mux}
		g.Go(func() error {
			if err := msrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			return nil
		})
		g.Go(func() error { <-ctx.Done(); return msrv.Close() })
	}
	return g.Wait()
}

// buildWork assembles the control plane when HARNESS_WORK_ENGINE_ENABLED
// is set: it shares the PostgreSQL pool, mounts /api/works, /api/events,
// /api/world and /api/actions on srv, and its loops run in the all and
// scheduler roles.
func (a *App) buildWork(ctx context.Context, control *cpsql.Store, srv *api.Server, specs map[string]plugin.Specs) error {
	flags := workengine.FlagsFromEnv(a.env)
	if !flags.Engine {
		return nil
	}
	workBroker, err := workSubscriberFor(a.Mode, a.broker, true)
	if err != nil {
		return err
	}
	exts, err := plugin.BuildAll(ctx, plugin.WorkExt, a.Host, specs["work_extension"])
	if err != nil {
		return err
	}
	deployment := deploymentOf(a.Config, a.env, srv.Audit != nil)
	var actionSecurity security.Authorizer
	if deployment.SecurityEnforced {
		actionSecurity = a.Host.Security
	}
	eng, err := workengine.New(workengine.Options{Store: control, SharedActivation: teamActivation(a.Store, control), Server: srv, Policy: a.Host.Policy, ActionSecurity: actionSecurity,
		Extensions: exts, Config: a.Config.Work, Flags: flags, Metrics: a.metrics.Reg, Log: a.log,
		Owner: workengine.Owner(a.Mode), Embedder: a.Host.Embedder, WorkBroker: workBroker,
		Deployment: deployment, Capabilities: capabilityNames(a.Config),
		Schema: func(ctx context.Context) (string, error) {
			return migrations.Current(ctx, a.Store.Pool())
		}})
	if err != nil {
		return err
	}
	// Run terminal events wake the owning Work at once (the stage poll and
	// the reconciler stay as the safety net).
	waker := eng.RunWaker()
	hostname, _ := os.Hostname()
	a.sinks = append(a.sinks, &eventsink.Dispatcher{ID: "work-run-waker", Sink: waker, Options: waker.SinkOptions(), Store: a.Store,
		Owner: fmt.Sprintf("%s-%d", hostname, os.Getpid()), Log: a.log.With("event_sink", "work-run-waker"), Metrics: a.metrics})
	srv.Extend(eng.API)
	eng.MirrorTriggers(a.triggers, flags)
	eng.AttachContext(a.envGatherer)
	a.work = eng
	return nil
}

// buildRevision is the VCS revision and Go version embedded by the toolchain.
func authConfigFor(e Env) *api.AuthConfig {
	mode := "token"
	for _, item := range strings.Split(e.str("HARNESS_AUTH_MODE", "dev"), ",") {
		if strings.TrimSpace(item) == "oidc" {
			mode = "oidc"
		}
	}
	if mode != "oidc" {
		return &api.AuthConfig{Mode: mode}
	}
	scopes := []string{"openid", "profile", "email", "offline_access"}
	if raw := e.str("HARNESS_OIDC_SCOPES", ""); raw != "" {
		scopes = strings.Fields(strings.ReplaceAll(raw, ",", " "))
	}
	return &api.AuthConfig{
		Mode:     "oidc",
		Issuer:   e.str("HARNESS_OIDC_ISSUER", ""),
		ClientID: e.str("HARNESS_OIDC_CLIENT_ID", ""),
		Audience: e.str("HARNESS_OIDC_AUDIENCE", ""),
		Scopes:   scopes,
	}
}

func buildRevision() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown build"
	}
	rev := ""
	for _, s := range bi.Settings {
		if s.Key == "vcs.revision" && len(s.Value) >= 7 {
			rev = s.Value[:7] + ", "
		}
	}
	return rev + bi.GoVersion
}
