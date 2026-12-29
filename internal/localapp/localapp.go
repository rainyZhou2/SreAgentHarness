// Package localapp assembles the single-process harness used by the desktop
// local runtime. It has no PostgreSQL, NATS, separate scheduler process:
// the SQLite store, kernel worker, API and event loop live in one process.
package localapp

import (
	"context"

	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/curate"
	curatewire "go-sre-harness/internal/curate/wire"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/envctx"
	"go-sre-harness/internal/eval"
	"go-sre-harness/internal/extensions"
	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/governance"
	"go-sre-harness/internal/graph"
	"go-sre-harness/internal/kernel"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/memory"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/planner"

	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/profile"
	"go-sre-harness/internal/reasoning"
	"go-sre-harness/internal/reasoning/improve"
	"go-sre-harness/internal/runsearch"
	"go-sre-harness/internal/sandbox"
	"go-sre-harness/internal/security"
	"go-sre-harness/internal/securityapi"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/tools/artifactq"
	"go-sre-harness/internal/tools/memsearch"
	runsearchtool "go-sre-harness/internal/tools/runsearch"
	"go-sre-harness/internal/tools/sandboxexec"
	"go-sre-harness/internal/trigger"
	"go-sre-harness/internal/verify"
	"go-sre-harness/internal/workengine"
	_ "go-sre-harness/plugins/models"
)

const tenant = "local"

type Config struct {
	DataDir   string
	DBPath    string
	HTTPAddr  string
	TokenFile string
	Log       *slog.Logger
	MaxRuns   int
	// LockHeld means the caller already holds the data directory lock
	// (AcquireLock) for the life of Run.
	LockHeld bool
	// OnReady is called once the store is open and the server is about to
	// accept requests (used to print the banner only when it is true).
	OnReady func()
	// ConfigFile is the optional JSON configuration (default
	// <DataDir>/harness.local.json, or HARNESS_LOCAL_CONFIG).
	ConfigFile string
}

// Run starts the local harness and blocks until ctx is cancelled.
func Run(ctx context.Context, cfg Config) error {
	if _, err := governance.ResolveTier(os.Getenv); err != nil {
		return err
	}
	if err := workengine.ValidateEventMode(os.Getenv); err != nil {
		return err
	}
	if cfg.HTTPAddr == "" {
		cfg.HTTPAddr = "127.0.0.1:0"
	}
	if cfg.DBPath == "" {
		cfg.DBPath = kernelPath(cfg.DataDir)
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.MaxRuns <= 0 {
		cfg.MaxRuns = 8
	}

	dailyLimit, err := gateway.ParseBudgetUSD(os.Getenv("HARNESS_MODEL_DAILY_BUDGET_USD"))
	if err != nil {
		return fmt.Errorf("HARNESS_MODEL_DAILY_BUDGET_USD: %w", err)
	}
	runLimit, err := gateway.ParseBudgetUSD(os.Getenv("HARNESS_RUN_MAX_COST_USD"))
	if err != nil {
		return fmt.Errorf("HARNESS_RUN_MAX_COST_USD: %w", err)
	}
	local, err := runtimeFile(cfg.DataDir, cfg.ConfigFile)
	if err != nil {
		return err
	}

	if cfg.DataDir != "" && !cfg.LockHeld {
		release, err := AcquireLock(cfg.DataDir)
		if err != nil {
			return err
		}
		defer release()
	}
	mode, err := security.ParseMode(os.Getenv("HARNESS_SECURITY_MODE"))
	if err != nil {
		return err
	}
	if err := checkLocalLayout(cfg.DataDir); err != nil {
		return err
	}
	if cfg.TokenFile == "" {
		// Standalone use (harness local): keep a token in the data directory.
		tf, _, err := EnsureToken(cfg.DataDir)
		if err != nil {
			return fmt.Errorf("local token: %w", err)
		}
		cfg.TokenFile = tf
	}
	if cfg.DBPath != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(cfg.DBPath), 0700); err != nil {
			return err
		}
		release, err := lockFile(cfg.DBPath + ".lock")
		if err != nil {
			return fmt.Errorf("lock local database: %w", err)
		}
		defer release()
	}
	store, err := localstore.OpenWithOptions(cfg.DBPath, localstore.Options{Database: local.limits(), ActiveRunLimit: local.ActiveRunLimit})
	if err != nil {
		return fmt.Errorf("open local store: %w", err)
	}
	defer store.Close()
	if up := store.Upgraded(); up != nil {
		cfg.Log.Warn("local database upgraded", "from", up.From, "to", up.To, "backup", up.Backup)
	}
	var pol policy.Gate = policy.Default()
	if local.Policy != nil {
		engine, err := policy.NewRuleEngine(*local.Policy, store)
		if err != nil {
			return fmt.Errorf("local config policy: %w", err)
		}
		pol = engine
	}
	pol = policy.Guarded(pol)
	rules := &profile.RulesFor{Loader: store}
	metrics := obs.NewMetrics()

	control, err := openLocalControl(ctx, store, local, mode, pol, metrics)
	if err != nil {
		return fmt.Errorf("open local control plane: %w", err)
	}
	service := control.security.Service
	environment := string(workengine.FlagsFromEnv(os.Getenv).Tier)
	service.Environment = environment
	if err := seedProfiles(ctx, store); err != nil {
		return err
	}

	objects := &artifact.FS{Root: filepath.Join(cfg.DataDir, "artifacts"), MaxBytes: local.ArtifactMaxBytes, MinFreeBytes: local.MinFreeBytes}
	arts := artifact.WithSecurity(objects, service)
	route, modelProviders, closeModels, err := configuredRoutes(ctx, cfg.Log)
	if err != nil {
		return err
	}
	defer closeModels()
	admission := gateway.Admission{DailyBudgetMicros: int64(dailyLimit * 1e6), RunBudgetMicros: int64(runLimit * 1e6)}
	modelGW := gateway.New(route, store, arts, admission, cfg.Log, modelProviders...)
	modelGW.SetSecurity(service)
	reg := tools.NewRegistry()
	reg.SetSecurity(service, environment)
	if err := service.Validate(reg.SecurityEnabled(), store.CommitGuardEnabled()); err != nil {
		return err
	}
	registerLocalTools(reg, os.Getenv, cfg.Log)
	reg.Register(artifactq.New(arts))
	reg.Register(verify.ReviewTool{})
	reg.Register(kernel.BatchTool{})
	reg.Register(kernel.LoadToolsTool{Registry: reg})
	if len(local.ToolOverlays) > 0 {
		reg.SetOverlays(local.ToolOverlays)
	}
	networks := []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("::1/128")}
	if raw := os.Getenv("HARNESS_EXTENSIONS_ALLOW_NETWORKS"); raw != "" {
		extra, err := extensions.ParseNetworks(raw)
		if err != nil {
			return fmt.Errorf("HARNESS_EXTENSIONS_ALLOW_NETWORKS: %w", err)
		}
		networks = append(networks, extra...)
	}
	extRT := &extensions.Runtime{Store: store, Log: cfg.Log.With("component", "extensions"),
		Options: extensions.Options{AllowStdio: strings.EqualFold(os.Getenv("HARNESS_MCP_ALLOW_STDIO"), "true"),
			Network: extensions.NetPolicy{Allow: networks}},
		Interval: 5 * time.Second, Models: modelGW}
	reg.SetTenantSource(extRT)

	assembler := cognitive.Assembler{PromptPrefixVersion: "sre-prefix-v6",
		ProfileRef: fmt.Sprintf("%s@%d", profile.DefaultID, profile.DefaultVersion), MaxContextTokens: 120_000,
		MaxObservationBytes: 16_000, MaxOutputTokens: 8_000}
	strategy := &cognitive.LLM{Gateway: modelGW, Artifacts: arts, Assembler: assembler, Alias: "sre-reasoning"}
	// Per-profile strategies carry the profile's evolvable reasoning layer
	// (learned playbook) into the prompt; versions are immutable, so each is
	// built once.
	llmFor := func(g *gateway.Gateway) profile.Factory {
		return func(spec profile.Spec) (cognitive.Strategy, error) {
			return &cognitive.LLM{Gateway: g, Artifacts: arts, Alias: "sre-reasoning",
				Assembler: assembler.Apply(cognitive.AssemblerOptions{Playbook: spec.Playbook()})}, nil
		}
	}
	strategies := &profile.Resolver{Loader: store, Factory: llmFor(modelGW)}
	var embedder memory.Embedder = memory.HashingEmbedder{Dims: 256}
	if he := memory.EmbedderFromEnv(os.Getenv, cfg.Log.With("component", "embedder")); he != nil {
		embedder = he
	}
	graphSvc := &graph.Service{Store: store, Tools: reg, Extensions: extRT, Log: cfg.Log.With("component", "graph")}
	retriever := memory.WithSecurityRetriever(&memory.Retriever{Store: store, Embedder: embedder, Artifacts: arts, TopK: 5}, service)
	reg.Register(memsearch.Tool{Retriever: retriever})
	runHistory := &runsearch.Searcher{Runs: store, Artifacts: arts}
	reg.Register(runsearchtool.Tool{Search: runHistory, Runs: store})
	if rt := os.Getenv("HARNESS_SANDBOX_RUNTIME"); rt != "" {
		// Opt-in: commands run in a container per call, without network or
		// credentials, in a per-run workspace under the data directory.
		image := os.Getenv("HARNESS_SANDBOX_IMAGE")
		if image == "" {
			image = "python:3.12-alpine"
		}
		sbx, err := sandbox.NewContainer(sandbox.ContainerConfig{Runtime: rt, Image: image,
			Root: filepath.Join(cfg.DataDir, "sandbox"), Log: cfg.Log.With("component", "sandbox")})
		if err != nil {
			cfg.Log.Warn("sandbox disabled", "err", err)
		} else {
			reg.Register(sandboxexec.Tool{Backend: sandbox.WithSecurity(sbx, service, environment)})
		}
	}
	offlineGW := gateway.New(route.Pinned(), gateway.NewMemLedger(), arts, gateway.Admission{}, cfg.Log, modelProviders...)
	offlineGW.SetSecurity(service)
	evalSvc := &eval.Service{Store: store, Artifacts: arts, Registry: reg, Log: cfg.Log.With("component", "eval"),
		// Offline replay uses its own ledger: evaluation calls belong to no
		// run and must not be charged to the tenant. The candidate's
		// reasoning layer is applied, so the gate measures the change.
		Factory: llmFor(offlineGW)}
	router, err := planner.NewRouter(orPatterns(local.PlannerReactPatterns, planner.ParsePatterns(os.Getenv("HARNESS_PLANNER_REACT_PATTERNS"), planner.DefaultReactPatterns)),
		orPatterns(local.PlannerFlowPatterns, planner.ParsePatterns(os.Getenv("HARNESS_PLANNER_FLOW_PATTERNS"), planner.DefaultFlowPatterns)))
	if err != nil {
		return err
	}
	if router, err = router.WithClassifier(os.Getenv("HARNESS_PLANNER_ROUTER_EXAMPLES")); err != nil {
		return err
	}
	deps := envctx.Deps{Registry: reg, Dependencies: store, Network: extensions.NetPolicy{Allow: networks}, Timeout: 5 * time.Second}
	var contextProviders []envctx.Provider
	for i, pc := range local.ContextProviders {
		p, err := envctx.Build(pc, deps)
		if err != nil {
			return fmt.Errorf("local config context_providers[%d]: %w", i, err)
		}
		contextProviders = append(contextProviders, p)
	}
	envGatherer := &envctx.Gatherer{Providers: contextProviders, Log: cfg.Log.With("component", "envctx")}
	offload := local.OutputOffloadBytes
	if offload == 0 {
		offload = kernel.DefaultOffloadBytes
	}
	plannerSvc := &planner.Service{Gateway: modelGW, Artifacts: arts, Profiles: store,
		Log: cfg.Log.With("component", "planner"), Observer: metrics,
		Config: planner.Config{ModelAlias: "sre-reasoning", MaxRepairs: 2, MaxNodes: 20,
			MaxOutputTokens: 8000, MaxChildren: 8, MaxTotalRuns: 24, MaxDepth: 3, MaxIterations: 8,
			MaxModelCalls: 40, MaxEstimatedTokens: 400000, ApprovalMode: "auto", ApprovalApprovers: 1,
			FallbackReact: true, Router: router,
			Cache: planner.NewMemoryCache(10*time.Minute, 256)}}

	worker := kernel.NewWorker(kernel.Config{ID: "local-worker", Compactor: localCompactor(modelGW, cfg.Log, len(route.Aliases["sre-reasoning"]) > 0), LeaseTTL: 30 * time.Second,
		RunMaxCostUSD: runLimit, StepTimeout: 2 * time.Minute, Checkpoints: true, Rules: rules, Planner: plannerSvc,
		Memory: retriever, PlanMemory: retriever, CapabilityMap: graphSvc,
		Skills: extRT, ToolToggles: store, PlanApprovers: 1, PlanApprovalMode: "auto", Observer: metrics,
		Context: envGatherer, OutputOffloadBytes: offload, Strategies: strategies,
		Verifier: &verify.Verifier{}, Calibration: &reasoning.CalibrationService{Store: store}},
		store, arts, strategy, reg, pol, cfg.Log)
	pool := kernel.NewPool(worker, cfg.MaxRuns)

	tokens, err := auth.LoadStaticTokens(cfg.TokenFile)
	if err != nil {
		return fmt.Errorf("load local token: %w", err)
	}
	server := &api.Server{Store: store, Artifacts: arts, DefaultProfile: profile.DefaultID, DefaultVersion: profile.DefaultVersion, ResolveProfile: evalSvc.ResolveProfile,
		AutoProfileID: profile.DefaultID, AutoProfileVersion: profile.DefaultVersion, PollInterval: 250 * time.Millisecond,
		StreamMode: api.StreamPoll, Log: cfg.Log, Rules: rules.Rules, Tools: reg, Policy: pol, Metrics: metrics,
		Graph:        graphSvc,
		Auth:         &auth.Chain{Authenticators: []auth.Authenticator{tokens}},
		BranchPolicy: domain.BranchQueue, MaxPendingTurn: 8}

	server.Extend(&extensions.API{Runtime: extRT, Registry: reg, Toggles: store,
		DefaultRules: func(ctx context.Context, tenantID string) (profile.Rules, string, error) {
			version, err := store.ActiveVersion(ctx, tenantID, profile.DefaultID)
			if err != nil {
				return profile.Rules{}, "", err
			}
			r, err := rules.Rules(ctx, tenantID, profile.DefaultID, version)
			return r, fmt.Sprintf("%s@%d", profile.DefaultID, version), err
		},
		ResolveModel: func(tenantID string) (string, string, error) {
			ep, err := modelGW.Resolve(gateway.Request{ModelAlias: "sre-reasoning"}, gateway.Scope{TenantID: tenantID})
			return ep.ID, ep.ModelID, err
		}})
	curator := &curate.Curator{Memories: curatewire.Memories(store), History: runHistory, Store: store}
	server.Extend(&securityapi.API{Revocations: control.security.Revocations})
	securedMemory := api.WithMemorySecurity(store, service)
	memoryAPI := &api.MemoryAPI{Store: securedMemory, Writer: memory.Writer{Embedder: embedder, Artifacts: arts}, Server: server, Curator: curator}
	server.Extend(memoryAPI)
	server.Extend(&api.EvalAPI{Service: evalSvc, Store: store, Server: server})
	// Reasoning quality, pattern library and on-demand improvement. The
	// desktop runtime never improves on a schedule.
	server.Extend(&api.ReasoningAPI{Store: store, Evolution: evalSvc, Server: server,
		Defaults: improve.Config{ProfileID: "sre-diagnosis"}})
	memWriter := memory.Writer{Embedder: embedder, Artifacts: arts}
	consolidator := &memory.Consolidator{Store: memory.WithSecurityConsolidationStore(store, service), Artifacts: arts, Writer: memWriter,
		SideEffecting: func(name string) bool {
			t, ok := reg.Lookup(name)
			return !ok || t.Descriptor().Risk.HasSideEffects()
		}, Interval: 5 * time.Second, Log: cfg.Log.With("component", "consolidator"),
		Hooks:   []memory.RunHook{reasoning.NewRecorder(store, arts, memWriter, cfg.Log.With("component", "reasoning"))},
		Indexer: &memory.Indexer{Store: store, Embedder: embedder, Log: cfg.Log.With("component", "memory_indexer")}}
	if err := extRT.Sync(ctx); err != nil {
		cfg.Log.Warn("initial extensions sync", "err", err)
	}
	if err := graphSvc.Sync(ctx, tenant); err != nil {
		cfg.Log.Warn("initial graph sync", "err", err)
	}
	work, err := buildLocalWork(ctx, cfg, local, server, pol, metrics, embedder, control)
	if err != nil {
		return err
	}
	memoryAPI.Governance = &memory.GovernanceService{Store: securedMemory, Authority: work.store}
	work.engine.AttachContext(envGatherer)
	retriever.Env = work.engine.MemoryEnv
	var triggers *trigger.Service
	if len(local.Triggers) > 0 {
		if triggers, err = trigger.New(local.Triggers, work.engine.Ingestor, store, cfg.Log.With("component", "trigger")); err != nil {
			return fmt.Errorf("local config triggers: %w", err)
		}
		server.Extend(&trigger.API{Service: triggers})
	}
	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var workers sync.WaitGroup
	start := func(run func(context.Context) error) {
		workers.Go(func() {
			if err := run(ctx); err != nil && ctx.Err() == nil {
				stop(err)
			}
		})
	}
	start(extRT.Run)
	start(work.run)
	httpSrv := &http.Server{Addr: cfg.HTTPAddr, Handler: server.Handler(), ReadHeaderTimeout: 10 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	workers.Go(func() {
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			stop(err)
		}
	})
	workers.Go(func() { runLoop(ctx, store, pool, cfg.Log) })
	workers.Go(func() { maintainStorage(ctx, store, objects, local, cfg.Log) })
	workers.Go(func() { reconcileLoop(ctx, store, graphSvc, cfg.Log) })
	workers.Go(func() { curateLoop(ctx, curator, curateInterval(os.Getenv), cfg.Log.With("component", "curator")) })
	start(consolidator.Run)
	if triggers != nil {
		start(triggers.RunSchedules)
	}
	cfg.Log.Info("local harness listening", "addr", ln.Addr(), "db", cfg.DBPath)
	if cfg.OnReady != nil {
		cfg.OnReady()
	}
	select {
	case <-ctx.Done():
	case err := <-store.Failures():
		stop(err)
	}
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	err = httpSrv.Shutdown(shutdown)
	if err != nil {
		err = errors.Join(err, httpSrv.Close())
	}
	workers.Wait()
	pool.Wait()
	if cause := context.Cause(ctx); !errors.Is(cause, context.Canceled) {
		err = errors.Join(err, cause)
	}
	return err
}

func runLoop(ctx context.Context, store *localstore.Store, pool *kernel.Pool, log *slog.Logger) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-store.Wake():
		}
		for _, id := range store.RunnableRuns() {
			if ctx.Err() != nil {
				return
			}
			pool.Handle(ctx, id, func(bool, time.Duration) {})
		}
	}
}

func reconcileLoop(ctx context.Context, store *localstore.Store, graphSvc *graph.Service, log *slog.Logger) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := store.ExpireApprovals(ctx, 100); err != nil {
				log.Warn("expire approvals", "err", err)
			}
			if _, err := store.RecoverExpiredLeases(ctx, 100); err != nil {
				log.Warn("recover leases", "err", err)
			}
			if err := graphSvc.Sync(ctx, tenant); err != nil {
				log.Warn("graph sync", "err", err)
			}

		}
	}
}

func seedProfiles(ctx context.Context, store *localstore.Store) error {
	_, err := store.RegisterProfile(ctx, tenant, profile.DefaultID, profile.DefaultVersion, []byte(profile.DefaultSpec))
	if err != nil && !errors.Is(err, domain.ErrVersionConflict) {
		return fmt.Errorf("seed profile: %w", err)
	}
	_, err = store.ActiveVersion(ctx, tenant, profile.DefaultID)
	if errors.Is(err, domain.ErrNotFound) {
		return store.SetActiveVersion(ctx, tenant, profile.DefaultID, profile.DefaultVersion)
	}
	return err
}

// orPatterns prefers patterns from the local file over the environment.
func orPatterns(fromFile, fromEnv []string) []string {
	if len(fromFile) > 0 {
		return fromFile
	}
	return fromEnv
}

func FirstNonEmpty(v ...string) string {
	for _, s := range v {
		if strings.TrimSpace(s) != "" {
			return s
		}
	}
	return ""
}

// curateInterval is how often the curator proposes clean-ups
// (HARNESS_CURATE_INTERVAL; default 24h; "off" or 0 disables the schedule,
// the API and CLI still run it on demand).
func curateInterval(getenv func(string) string) time.Duration {
	v := strings.TrimSpace(getenv("HARNESS_CURATE_INTERVAL"))
	switch strings.ToLower(v) {
	case "":
		return 24 * time.Hour
	case "off", "0", "false":
		return 0
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < time.Minute {
		return 24 * time.Hour
	}
	return d
}

// curateLoop proposes memory clean-ups one minute after start and then every
// interval. It only creates proposals; a person decides.
func curateLoop(ctx context.Context, c *curate.Curator, every time.Duration, log *slog.Logger) {
	if every <= 0 {
		return
	}
	wait := time.Minute
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		rep, err := c.Run(ctx, tenant)
		switch {
		case err != nil && ctx.Err() == nil:
			log.Warn("memory curation failed", "err", err)
		case rep.Total() > 0:
			log.Info("memory curation proposed clean-ups", "new", rep.Total(), "examined", rep.Examined)
		}
		wait = every
	}
}
