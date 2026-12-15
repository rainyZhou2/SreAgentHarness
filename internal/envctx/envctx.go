// Package envctx gathers environment facts (topology, ownership, on-call,
// recent changes, ...) from pluggable context providers. The framework knows
// no specific CMDB, deployment system or tracing backend: providers are
// configured data sources, and their facts are rendered as untrusted data.
package envctx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/memory"
)

// Query describes the run the facts are for.
type Query struct {
	TenantID string
	RunID    string
	Goal     string
	Services []string
	Incident string
	Labels   map[string]string
	// Start/End is the run's time window (zero when unknown).
	Start, End time.Time
	Now        time.Time
}

// Provider returns facts for a query. Providers must be read-only and
// respect ctx cancellation.
type Provider interface {
	Name() string
	Facts(ctx context.Context, q Query) ([]domain.ContextFact, error)
}

// Limits bound what a gatherer contributes to a prompt.
const (
	DefaultMaxFacts       = 30
	DefaultMaxSummary     = 600
	DefaultTimeout        = 5 * time.Second
	DefaultTotalTimeout   = 10 * time.Second
	DefaultMaxConcurrency = 4
)

// GatherReport summarizes one bounded concurrent snapshot pass across providers.
type GatherReport struct {
	Facts    []domain.ContextFact `json:"facts"`
	TimedOut []string             `json:"timed_out,omitempty"`
	Failed   map[string]string    `json:"failed,omitempty"`
	Duration time.Duration        `json:"duration"`
	Partial  bool                 `json:"partial,omitempty"`
}

// Gatherer runs providers concurrently and normalizes their facts.
type Gatherer struct {
	Providers      []Provider
	Timeout        time.Duration // per provider (default 5s)
	TotalTimeout   time.Duration // total budget across all providers (default 10s when >0, else unbounded beyond ctx)
	MaxConcurrency int           // max concurrent provider calls (default 4 when <=0)
	MaxFacts       int           // default 30
	MaxSummary     int           // runes per summary (default 600)
	Log            *slog.Logger
	// OnFacts, when set, receives the normalized facts of every gather
	// (e.g. to keep them as World history). It must not block for long.
	OnFacts func(ctx context.Context, q Query, facts []domain.ContextFact)
}

// Gather returns at most MaxFacts facts. Provider errors are logged and do
// not fail the run: environment facts are hints, not prerequisites.
func (g *Gatherer) Gather(ctx context.Context, q Query) []domain.ContextFact {
	return g.GatherWithReport(ctx, q).Facts
}

// GatherWithReport concurrently queries configured providers within
// MaxConcurrency and TotalTimeout, preserving partial results when optional
// providers time out or fail.
func (g *Gatherer) GatherWithReport(ctx context.Context, q Query) GatherReport {
	started := time.Now()
	if g == nil || len(g.Providers) == 0 {
		return GatherReport{}
	}
	timeout := g.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	totalTimeout := g.TotalTimeout
	if totalTimeout > 0 && timeout > totalTimeout {
		timeout = totalTimeout
	}
	maxConc := g.MaxConcurrency
	if maxConc <= 0 {
		maxConc = DefaultMaxConcurrency
	}
	maxFacts := g.MaxFacts
	if maxFacts <= 0 {
		maxFacts = DefaultMaxFacts
	}
	maxSummary := g.MaxSummary
	if maxSummary <= 0 {
		maxSummary = DefaultMaxSummary
	}
	log := g.Log
	if log == nil {
		log = slog.Default()
	}

	gctx := ctx
	var gcancel context.CancelFunc
	if totalTimeout > 0 {
		gctx, gcancel = context.WithTimeout(ctx, totalTimeout)
		defer gcancel()
	}

	results := make([][]domain.ContextFact, len(g.Providers))
	var repMu sync.Mutex
	var timedOut []string
	failed := map[string]string{}
	sem := make(chan struct{}, maxConc)
	var wg sync.WaitGroup
	for i, p := range g.Providers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					log.Error("context provider panicked", "provider", p.Name(), "panic", fmt.Sprint(r))
					repMu.Lock()
					failed[p.Name()] = fmt.Sprintf("panic: %v", r)
					repMu.Unlock()
				}
			}()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-gctx.Done():
				repMu.Lock()
				timedOut = append(timedOut, p.Name())
				repMu.Unlock()
				return
			}
			pctx, cancel := context.WithTimeout(gctx, timeout)
			defer cancel()
			facts, err := p.Facts(pctx, q)
			if err != nil {
				log.Warn("context provider", "provider", p.Name(), "run_id", q.RunID, "err", err)
				repMu.Lock()
				if errors.Is(err, context.DeadlineExceeded) || errors.Is(pctx.Err(), context.DeadlineExceeded) || errors.Is(gctx.Err(), context.DeadlineExceeded) {
					timedOut = append(timedOut, p.Name())
				} else {
					failed[p.Name()] = err.Error()
				}
				repMu.Unlock()
				return
			}
			for j := range facts {
				if facts[j].Provider == "" {
					facts[j].Provider = p.Name()
				}
			}
			results[i] = facts
		}()
	}
	wg.Wait()
	sort.Strings(timedOut)
	var out []domain.ContextFact
	seen := map[string]bool{}
	for _, facts := range results {
		for _, f := range facts {
			f, ok := normalize(f, maxSummary)
			if !ok {
				continue
			}
			key := f.Provider + "|" + f.Kind + "|" + f.Subject + "|" + f.Summary
			if seen[key] {
				continue
			}
			seen[key] = true
			out = append(out, f)
		}
	}
	// Deterministic order: newest timed facts first, then by provider/kind.
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if (a.At != nil) != (b.At != nil) {
			return a.At != nil
		}
		if a.At != nil && !a.At.Equal(*b.At) {
			return a.At.After(*b.At)
		}
		if a.Provider != b.Provider {
			return a.Provider < b.Provider
		}
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		return a.Subject < b.Subject
	})
	if len(out) > maxFacts {
		out = out[:maxFacts]
	}
	if g.OnFacts != nil && len(out) > 0 {
		g.OnFacts(ctx, q, out)
	}
	rep := GatherReport{
		Facts:    out,
		TimedOut: timedOut,
		Duration: time.Since(started),
		Partial:  len(timedOut) > 0 || len(failed) > 0,
	}
	if len(failed) > 0 {
		rep.Failed = failed
	}
	return rep
}

func normalize(f domain.ContextFact, maxSummary int) (domain.ContextFact, bool) {
	f.Summary = strings.TrimSpace(f.Summary)
	if f.Summary == "" {
		return f, false
	}
	if poisoned, _ := memory.PoisonCheck(f.Summary); poisoned {
		// Facts that read like instructions to the model are dropped.
		return f, false
	}
	f.Summary, _ = memory.Redact(f.Summary)
	f.Summary = clip(f.Summary, maxSummary)
	f.Kind = clip(strings.TrimSpace(f.Kind), 40)
	if f.Kind == "" {
		f.Kind = "note"
	}
	f.Subject = clip(strings.TrimSpace(f.Subject), 120)
	f.Provider = clip(f.Provider, 60)
	f.Ref = clip(f.Ref, 300)
	if f.Trust == "" {
		f.Trust = "T3"
	}
	if f.At != nil {
		t := f.At.UTC()
		f.At = &t
	}
	return f, true
}

func clip(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

// Services resolves the services a run is about: the pinned goal context
// first, then "service=<name>" tokens in the goal.
func Services(gc *domain.GoalContext, goal string) []string {
	var out []string
	if gc != nil {
		out = append(out, gc.Services...)
	}
	if s := memory.ServiceFromGoal(goal); s != "" {
		out = append(out, s)
	}
	return domain.NormalizeServices(out)
}
