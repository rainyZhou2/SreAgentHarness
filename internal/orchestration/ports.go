// Package orchestration drives Works through their pinned templates: it
// claims due Works, starts and observes kernel runs, waits on durable
// watches, proposes and executes actions through the action runtime, and
// verifies outcomes. It also hosts the event ingestor, the watch
// reconciler and the recovery sweeps.
//
// The database is the source of truth: every decision is one ApplyWork
// mutation (version CAS plus lease check), every wait is a watch or a
// wake_at, so any replica can resume any Work after a crash. The kernel is
// used only through its public run API; it never imports this package.
package orchestration

import (
	"context"
	"errors"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/world"
)

// RunRequest reserves one non-executable Run until its Work owner is committed.
type RunRequest struct {
	WorkID          string
	Generation      int
	StageID         string
	TenantID        string
	ActorID         string
	Goal            string
	ProfileID       string
	ProfileVersion  int64
	Mode            string
	DataClass       string
	ReceivedAt      time.Time
	Window          *domain.TimeWindow
	Incident        string
	Services        []string
	ReadOnly        bool
	AllowedTools    []string
	ToolsRestricted bool
	Labels          map[string]string
	Source          string
	IdempotencyKey  string
}

// RunState is what the orchestrator needs from a run.
type RunState struct {
	Status        string
	Terminal      bool
	Succeeded     bool
	NeedsHuman    bool
	FailureReason string
	// Result is the raw result document (bounded), when terminal.
	Result []byte
	// Observations are resolved from committed kernel artifacts, never
	// from the model's descriptions of the observations.
	Owner        *domain.WorkRunOwner
	Observations []evidence.Record
}

// Runs is the kernel port.
type Runs interface {
	ReserveRun(ctx context.Context, req RunRequest) (runID string, err error)
	ActivateRun(ctx context.Context, req work.RunActivation) error
	RunState(ctx context.Context, tenantID, runID string) (RunState, error)
	CancelRun(ctx context.Context, tenantID, runID, actorID, reason, key string) error
}

// WorldFacts adapts world.Service to outcome.StateSource.
type WorldFacts struct{ World *world.Service }

// CurrentFact implements outcome.StateSource.
func (w WorldFacts) CurrentFact(ctx context.Context, tenantID, subject, predicate string, at time.Time) (outcome.FactValue, bool, error) {
	if w.World == nil || w.World.Store == nil {
		return outcome.FactValue{}, false, errors.New("world store unavailable")
	}
	facts, err := w.World.Store.FactsAt(ctx, tenantID, []string{subject}, []string{predicate}, at, at)
	if err != nil {
		return outcome.FactValue{}, false, err
	}
	snapshot := world.Snapshot{Facts: facts}
	fact, ok, conflict := snapshot.Value(subject, predicate)
	if conflict {
		return outcome.FactValue{}, false, errors.New("conflicting world facts")
	}
	if !ok {
		return outcome.FactValue{}, false, nil
	}
	if fact.ExpiresAt != nil && !fact.ExpiresAt.After(at) {
		return outcome.FactValue{}, false, errors.New("world fact expired")
	}
	return outcome.FactValue{Value: fact.Value, ObservedAt: fact.SeenBy(at), ValidFrom: fact.ValidFrom, Ref: "fact:" + fact.ID}, true, nil
}

// WorkRun identifies reservation provenance, not the current Work authority.
type WorkRun struct {
	TenantID   string
	RunID      string
	WorkID     string
	Generation int
	StageID    string
}

// RunInventory scans nonterminal Work reservations using a bounded RunID cursor.
type RunInventory interface {
	ListWorkRuns(ctx context.Context, after string, limit int) ([]WorkRun, error)
}
