package app

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/pg"
	"go-sre-harness/internal/workbench"
	"go-sre-harness/internal/workeval"
)

const workBenchUsage = `usage:
  harness work-bench blind-http [-rounds 1] [-seed 71] [-model alias] [-business] [-out report.json]
  harness work-bench run <case.json|dir> [-baseline summary.json] [-out results.json] [-write-baseline summary.json]
  harness work-bench compare <case.json> -variants <variants.json> [-live decision.json] [-out comparison.json]
  harness work-bench split <case.json|dir> -by <incident_batch|cutoff_time|region|version> [-holdout v1,v2] [-cutoff RFC3339] [-ratio 0.3] [-evidence-cutoff 15m] [-out split.json]
  harness work-bench freeze <case.json|dir> -policy <policy.json> -out <new-index.json>
  harness work-bench seal <manifest.json> -ledger new.db -judge-key <hex> [-dataset <index.json>]
  harness work-bench judge <manifest.json> -probes results.json [-ledger judge.db -signature <hex>] [-out report.json]
  harness work-bench report <case.json|dir> [-variants <variants.json>] [-recovery-budget 30m] [-out report.json]
  harness work-bench reliability <study.json> [-out comparison.json]
  harness work-bench timeline -tenant <id> -work <id> -out timeline.json
  harness work-bench playback <timeline.json> -at 15m
  harness work-bench fork <recording.json> -digest sha256:... -step N [-against other.json -other-digest sha256:...] [-html]
                         [-local-model name (-endpoint loopback-url | -model-socket /path/to/inference.sock) -ledger new-dir]
  harness work-bench record -tenant <id> -work <id> [-out case.json]     (needs HARNESS_DATABASE_URL)
  harness work-bench replay -tenant <id> -work <id> [-out result.json]   (needs HARNESS_DATABASE_URL)
  harness work-bench load [-store sqlite|postgres] [-works N] [-events N] [-snapshots N] [-concurrency N]
                          [-replicas N] [-budget budget.json] [-out report.json]

run executes benchmark cases on a simulated clock against an in-memory
control plane and exits 1 when a case fails or the summary regresses
against the baseline. record exports a Work as a replayable case; replay
records it, runs it and compares the replay with the original scorecard.
load measures p50/p95/p99 of Work creation, event correlation, the wake
lag of due Works and world snapshots on the real clock, and exits 1 when a
series breaks the budget. -store postgres uses HARNESS_DATABASE_URL, which
must be a migrated scratch database: load writes under tenant "load".`

// WorkBench runs the work-bench subcommand and returns the exit code.
func WorkBench(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, workBenchUsage)
		return 2
	}
	if args[0] == "fork" {
		return workBenchFork(ctx, args[1:], stdout, stderr)
	}
	fs := flag.NewFlagSet("work-bench "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	at := fs.Duration("at", 0, "elapsed time since incident creation (playback)")
	live := fs.String("live", "", "query the configured model endpoint with this decision specification")
	variants := fs.String("variants", "", "JSON list of isolated replay variants")
	baseline := fs.String("baseline", "", "baseline summary JSON (run)")
	writeBaseline := fs.String("write-baseline", "", "write the run summary as a new baseline (run)")
	out := fs.String("out", "", "write the JSON output to this file instead of stdout")
	tenant := fs.String("tenant", "", "tenant id (record, replay)")
	workID := fs.String("work", "", "Work id (record, replay)")
	splitBy := fs.String("by", "incident_batch", "split: incident_batch | cutoff_time | region | version")
	splitHoldout := fs.String("holdout", "", "split: comma-separated holdout batch/region/version values")
	splitCutoff := fs.String("cutoff", "", "split: RFC 3339 cutoff timestamp (for -by cutoff_time)")
	splitRatio := fs.Float64("ratio", 0.3, "split: holdout ratio in (0,1) for hash-based incident_batch")
	evidenceCut := fs.Duration("evidence-cutoff", 0, "split: strip scripted signals/facts/evidence after this offset on holdout cases")
	recoveryBudget := fs.Duration("recovery-budget", 30*time.Minute, "report: time-bounded verified recovery budget")
	lo := workbench.DefaultLoadOptions()
	storeKind := fs.String("store", "sqlite", "load: sqlite (temporary file) or postgres (HARNESS_DATABASE_URL)")
	budget := fs.String("budget", "", "load: JSON budget, e.g. {\"work_create\":{\"p95_ms\":50}}")
	fs.IntVar(&lo.Works, "works", lo.Works, "load: Works to create")
	fs.IntVar(&lo.Events, "events", lo.Events, "load: events to ingest")
	fs.IntVar(&lo.Subjects, "subjects", lo.Subjects, "load: distinct subjects")
	fs.IntVar(&lo.Snapshots, "snapshots", lo.Snapshots, "load: snapshots to build")
	fs.IntVar(&lo.Concurrency, "concurrency", lo.Concurrency, "load: concurrent clients")
	fs.IntVar(&lo.Replicas, "replicas", lo.Replicas, "load: orchestrator replicas")
	cmd, rest := args[0], args[1:]
	var blind workbench.BlindOptions
	if cmd == "blind-http" {
		fs.IntVar(&blind.Rounds, "rounds", 1, "rounds of seven fault trials (1-16)")
		fs.Uint64Var(&blind.Seed, "seed", 71, "fault ordering and partial outage seed")
		fs.StringVar(&blind.Model, "model", "", "explicit model name on the configured benchmark gateway")
		fs.BoolVar(&blind.Business, "business", false, "check a second shard and response content before confirming recovery")
	}
	policy := fs.String("policy", "", "freeze: incident isolation and contract digests")
	archive := trialOptions{}
	fs.StringVar(&archive.dataset, "dataset", "", "seal: reviewed holdout index")
	fs.StringVar(&archive.path, "ledger", "", "private trial ledger")
	fs.StringVar(&archive.key, "judge-key", "", "Ed25519 public key in hex")
	fs.StringVar(&archive.signature, "signature", "", "Ed25519 probe signature in hex")
	probes := fs.String("probes", "", "judge: independent post-window observations")
	var path string
	if (cmd == "run" || cmd == "compare" || cmd == "playback" || cmd == "split" || cmd == "freeze" || cmd == "report" || cmd == "judge" || cmd == "seal" || cmd == "reliability") && len(rest) > 0 && rest[0] != "" && rest[0][0] != '-' {
		path, rest = rest[0], rest[1:]
	}
	if err := fs.Parse(rest); err != nil {
		return 2
	}
	emit := func(v any) error {
		b := workbench.MarshalIndent(v)
		if *out != "" {
			return os.WriteFile(*out, b, 0o600)
		}
		_, err := stdout.Write(b)
		return err
	}
	runner := &workbench.Runner{}
	switch cmd {
	case "blind-http":
		if fs.NArg() != 0 || *live != "" || *variants != "" {
			fmt.Fprintln(stderr, workBenchUsage)
			return 2
		}
		if blind.Model != "" {
			gen, closeClient, err := benchGateway([]workbench.Variant{{Model: blind.Model}}, getenv)
			if err != nil {
				fmt.Fprintln(stderr, err)
				return 2
			}
			defer closeClient()
			blind.Generator = gen
		}
		ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
		defer cancel()
		report, err := workbench.RunBlindHTTP(ctx, blind)
		if err == nil {
			err = emit(report)
		}
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		return 0
	case "reliability":
		if path == "" || fs.NArg() != 0 {
			fmt.Fprintln(stderr, workBenchUsage)
			return 2
		}
		report, err := workbench.RunReliabilityStudy(ctx, path)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 2
		}
		if err := emit(report); err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		if report.Decision != "review" {
			return 1
		}
		return 0
	case "compare":
		if path == "" || *variants == "" || fs.NArg() != 0 {
			fmt.Fprintln(stderr, workBenchUsage)
			return 2
		}
		cases, err := workbench.LoadCases(path)
		if err != nil || len(cases) != 1 {
			fmt.Fprintln(stderr, "work-bench: expected one case", err)
			return 2
		}
		list, err := workbench.LoadVariants(*variants)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 2
		}
		var report workbench.Experiment
		if *live != "" {
			report, err = liveComparison(ctx, runner, cases[0], list, *live, getenv)
		} else {
			report, err = runner.Compare(ctx, cases[0], list)
		}
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		if err := emit(report); err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		if !report.Passed {
			return 1
		}
		return 0
	case "run":
		if path == "" {
			fmt.Fprintln(stderr, workBenchUsage)
			return 2
		}
		cases, err := workbench.LoadCases(path)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 2
		}
		var base *workeval.Summary
		if *baseline != "" {
			b, err := os.ReadFile(*baseline)
			if err != nil {
				fmt.Fprintln(stderr, "work-bench:", err)
				return 2
			}
			base = &workeval.Summary{}
			if err := json.Unmarshal(b, base); err != nil {
				fmt.Fprintln(stderr, "work-bench: baseline:", err)
				return 2
			}
		}
		suite, err := runner.RunSuite(ctx, cases, base)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		for _, r := range suite.Results {
			mark := "PASS"
			if !r.Passed {
				mark = "FAIL"
			}
			fmt.Fprintf(stderr, "%s  %-36s status=%-10s gates=%v runs=%d sim=%.0fs\n", mark, r.Case, r.Status,
				r.Scorecard.FailedGates, r.Scorecard.Runs, r.SimulatedSeconds)
			for _, f := range r.Failures {
				fmt.Fprintf(stderr, "      - %s\n", f)
			}
		}
		for _, reg := range suite.Regressions {
			fmt.Fprintf(stderr, "REGRESSION  %s\n", reg)
		}
		fmt.Fprintf(stderr, "%d passed, %d failed\n", suite.Passed, suite.Failed)
		if err := emit(suite); err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		if *writeBaseline != "" {
			if err := os.WriteFile(*writeBaseline, workbench.MarshalIndent(suite.Summary), 0o600); err != nil {
				fmt.Fprintln(stderr, "work-bench:", err)
				return 1
			}
		}
		if !suite.OK() {
			return 1
		}
		return 0
	case "load":
		return workBenchLoad(ctx, *storeKind, lo, *budget, getenv, stderr, emit)
	case "playback":
		if path == "" || fs.NArg() != 0 || *at < 0 {
			fmt.Fprintln(stderr, workBenchUsage)
			return 2
		}
		var h workbench.History
		raw, err := os.ReadFile(path)
		if err != nil || json.Unmarshal(raw, &h) != nil {
			fmt.Fprintln(stderr, "work-bench: invalid timeline file")
			return 2
		}
		h, err = h.Until(*at)
		if err == nil {
			err = emit(h)
		}
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		return 0
	case "timeline", "record", "replay":
		if *tenant == "" || *workID == "" {
			fmt.Fprintln(stderr, workBenchUsage)
			return 2
		}
		store, closeStore, err := openControlPlane(ctx, getenv)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 2
		}
		defer closeStore()
		tctx := pg.WithTenant(ctx, *tenant)
		if cmd == "timeline" {
			h, err := workbench.Capture(tctx, store, *tenant, *workID)
			if err == nil {
				err = emit(h)
			}
			if err != nil {
				fmt.Fprintln(stderr, "work-bench:", err)
				return 1
			}
			return 0
		}
		if cmd == "record" {
			c, err := workbench.Record(tctx, store, *tenant, *workID)
			if err != nil {
				fmt.Fprintln(stderr, "work-bench:", err)
				return 1
			}
			if err := emit(c); err != nil {
				fmt.Fprintln(stderr, "work-bench:", err)
				return 1
			}
			return 0
		}
		cmp, err := workbench.Replay(tctx, runner, store, &workeval.Evaluator{Ledger: store}, *tenant, *workID)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		for _, d := range cmp.Diffs {
			fmt.Fprintln(stderr, "DIFF ", d)
		}
		for _, f := range cmp.Replay.Failures {
			fmt.Fprintln(stderr, "FAIL ", f)
		}
		if err := emit(cmp); err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		if !cmp.Match {
			return 1
		}
		return 0
	case "freeze":
		if path == "" || fs.NArg() != 0 || *policy == "" || *out == "" {
			fmt.Fprintln(stderr, workBenchUsage)
			return 2
		}
		cases, err := workbench.LoadCases(path)
		if err == nil {
			var digest string
			digest, err = workbench.FreezeDataset(cases, *policy, *out)
			if err == nil {
				err = json.NewEncoder(stdout).Encode(map[string]string{"dataset_digest": digest})
			}
		}
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		return 0
	case "split":
		if path == "" || fs.NArg() != 0 {
			fmt.Fprintln(stderr, workBenchUsage)
			return 2
		}
		cases, err := workbench.LoadCases(path)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 2
		}
		var opts workbench.SplitOptions
		opts.By = workbench.SplitAxis(strings.TrimSpace(*splitBy))
		opts.HoldoutRatio = *splitRatio
		if *splitHoldout != "" {
			for _, part := range strings.Split(*splitHoldout, ",") {
				if p := strings.TrimSpace(part); p != "" {
					opts.HoldoutValues = append(opts.HoldoutValues, p)
				}
			}
		}
		if *splitCutoff != "" {
			ts, err := time.Parse(time.RFC3339, strings.TrimSpace(*splitCutoff))
			if err != nil {
				fmt.Fprintln(stderr, "work-bench: -cutoff:", err)
				return 2
			}
			opts.CutoffTime = ts
		}
		if *evidenceCut > 0 {
			d := cpkit.Duration(*evidenceCut)
			opts.EvidenceCut = &d
		}
		res, err := workbench.SplitDataset(cases, opts)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 2
		}
		fmt.Fprintf(stderr, "split by %s: train=%d holdout=%d sanitized=%d\n", res.Axis, len(res.Train), len(res.Holdout), res.SanitizedCases)
		if err := emit(res); err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		return 0
	case "seal", "judge":
		if path == "" || fs.NArg() != 0 || *live != "" || cmd == "judge" && *probes == "" {
			fmt.Fprintln(stderr, workBenchUsage)
			return 2
		}
		if cmd == "seal" || archive.path != "" || archive.key != "" || archive.signature != "" || archive.dataset != "" {
			if *out != "" {
				fmt.Fprintln(stderr, "sealed output uses stdout only")
				return 2
			}
			ok, err := archive.run(ctx, cmd, path, *probes, emit)
			if err != nil {
				fmt.Fprintln(stderr, "work-bench:", err)
				return 2
			}
			if !ok {
				return 1
			}
			return 0
		}
		report, err := workbench.JudgeTrials(ctx, path, *probes)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 2
		}
		if err := emit(report); err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		if report.Verdict != "PASS" {
			return 1
		}
		return 0
	case "report":
		if path == "" || fs.NArg() != 0 {
			fmt.Fprintln(stderr, workBenchUsage)
			return 2
		}
		cases, err := workbench.LoadCases(path)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 2
		}
		repOpts := workbench.ReportOptions{RecoveryBudget: *recoveryBudget}
		if *variants != "" {
			list, err := workbench.LoadVariants(*variants)
			if err != nil {
				fmt.Fprintln(stderr, "work-bench:", err)
				return 2
			}
			paired, err := runner.CompareExperimentVariants(ctx, cases, list, repOpts)
			if err != nil {
				fmt.Fprintln(stderr, "work-bench:", err)
				return 1
			}
			if err := emit(paired); err != nil {
				fmt.Fprintln(stderr, "work-bench:", err)
				return 1
			}
			return 0
		}
		rep, err := runner.EvaluateExperimentSuite(ctx, cases, repOpts)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		if err := emit(rep); err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		return 0
	}
	fmt.Fprintln(stderr, workBenchUsage)
	return 2
}

// openControlPlane opens the control-plane store from HARNESS_DATABASE_URL (RLS on).
func openControlPlane(ctx context.Context, getenv func(string) string) (*cpsql.Store, func(), error) {
	url := getenv("HARNESS_DATABASE_URL")
	if url == "" {
		return nil, nil, errors.New("HARNESS_DATABASE_URL is required")
	}
	settings, err := databaseConfig(getenv)
	if err != nil {
		return nil, nil, err
	}
	cfg, err := settings.writer(url)
	if err != nil {
		return nil, nil, err
	}
	cfg.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}
	store := settings.control(pool, nil)
	return store, func() { store.Close(); pool.Close() }, nil
}

func workBenchLoad(ctx context.Context, kind string, opt workbench.LoadOptions, budgetPath string,
	getenv func(string) string, stderr io.Writer, emit func(any) error) int {
	var b workbench.LoadBudget
	if budgetPath != "" {
		raw, err := os.ReadFile(budgetPath)
		if err == nil {
			err = json.Unmarshal(raw, &b)
		}
		if err != nil {
			fmt.Fprintln(stderr, "work-bench: budget:", err)
			return 2
		}
	}
	var store *cpsql.Store
	switch kind {
	case "sqlite":
		dir, err := os.MkdirTemp("", "harness-load-")
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		defer os.RemoveAll(dir)
		s, err := cpsql.OpenSQLite(filepath.Join(dir, "load.db"))
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 1
		}
		defer s.Close()
		store = s
	case "postgres":
		url := getenv("HARNESS_DATABASE_URL")
		if url == "" {
			fmt.Fprintln(stderr, "work-bench: HARNESS_DATABASE_URL is required for -store postgres")
			return 2
		}
		settings, err := databaseConfig(getenv)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 2
		}
		cfg, err := settings.writer(url)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 2
		}
		cfg.MaxConns = int32(max(opt.Concurrency, 1) + 4*max(opt.Replicas, 1) + 2)
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			fmt.Fprintln(stderr, "work-bench:", err)
			return 2
		}
		defer pool.Close()
		store = settings.control(pool, nil)
		defer store.Close()
	default:
		fmt.Fprintln(stderr, "work-bench: -store must be sqlite or postgres")
		return 2
	}
	rep, err := workbench.Load(ctx, store, kind, opt)
	if err != nil {
		fmt.Fprintln(stderr, "work-bench:", err)
		return 1
	}
	rep.Violations = b.Check(rep)
	for _, name := range []string{workbench.LoadWorkCreate, workbench.LoadCorrelation, workbench.LoadWakeLag, workbench.LoadSnapshot} {
		p := rep.Metrics[name]
		fmt.Fprintf(stderr, "%-12s n=%-6d p50=%7.2fms p95=%7.2fms p99=%7.2fms max=%7.2fms %6.0f/s errors=%d\n",
			name, p.Count, p.P50, p.P95, p.P99, p.Max, p.PerSecond, p.Errors)
	}
	for _, v := range rep.Violations {
		fmt.Fprintln(stderr, "BUDGET ", v)
	}
	if err := emit(rep); err != nil {
		fmt.Fprintln(stderr, "work-bench:", err)
		return 1
	}
	if len(rep.Violations) > 0 {
		return 1
	}
	for _, p := range rep.Metrics {
		if p.Errors > 0 {
			return 1
		}
	}
	return 0
}
