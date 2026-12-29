// Package cognitive defines reasoning strategies. A strategy turns a pinned
// context into a Decision artifact; it never touches the database, never
// executes tools and cannot bypass the policy gate (§7.5, §15.3).
package cognitive

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/tools"
)

// FlowNode is the child-run view of one orchestration DSL node.
type FlowNode struct {
	MaxInputTokens int            `json:"max_input_tokens,omitempty"`
	ID             string         `json:"id"`
	Type           string         `json:"type"` // agent | tool | subflow
	Role           string         `json:"role,omitempty"`
	Prompt         string         `json:"prompt,omitempty"`
	Tools          []string       `json:"tools,omitempty"`
	ModelAlias     string         `json:"model_alias,omitempty"`
	MaxSteps       int            `json:"max_steps,omitempty"`
	Tool           string         `json:"tool,omitempty"`
	Args           map[string]any `json:"args,omitempty"`
	Input          map[string]any `json:"input,omitempty"`
}

type ReasoningInput struct {
	observationLimit      int
	Speculations          int                     `json:"-"`
	PreviousProgress      domain.EvidenceProgress `json:"-"`
	Progress              domain.EvidenceProgress `json:"-"`
	ObservedSinceDecision bool                    `json:"-"`
	PinSkills             bool                    `json:"-"`
	Goal                  string
	StepSeq               int64
	ContextSnapshotID     string
	// Instructions, when set, replaces the assembler's default role text for
	// this run (flow agent nodes). Trust rules are still appended.
	Instructions string
	// FlowNode is set for child runs created by the orchestration DSL.
	FlowNode     *FlowNode
	Observations []domain.Observation // committed results of earlier steps, in order
	Evidence     []domain.Evidence    // operator evidence pinned in the snapshot
	Tools        []tools.Descriptor   // tool schemas visible to the model
	Skills       []Skill              // tenant skills (operator-installed playbooks)
	// HasToolSteps reports that this run already executed a tool, so the
	// request is past the initial intent analysis.
	HasToolSteps bool
	// MaxSteps is the profile's step budget; 0 means unlimited.
	MaxSteps int
	// CapabilityMap is the optional [E] summary of capabilities related to
	// the services in the goal. Empty when the profile disables it.
	CapabilityMap []string
	// Time is the run context pinned in the goal artifact (received_at,
	// incident window, services). Nil for runs created before it existed.
	Time *domain.GoalContext
	// Facts are environment facts from context providers, pinned per run.
	Facts []domain.ContextFact

	// v1.1 context (§29, §33): all of it is pinned by the snapshot.
	Call         CallScope
	Conversation []ConversationMessage // earlier turns on the branch (the recent window)
	// ConversationDigest condenses the earlier turns outside the window
	// ("" when every earlier message is in Conversation).
	ConversationDigest string `json:"conversation_digest,omitempty"`
	// Notes are the agent's live memory notes: this run's working notes,
	// the session's short-term notes (carried from earlier turns) and the
	// user / long_term writes it made in this run.
	Notes []domain.Note `json:"notes,omitempty"`
	// NoteState is the note set behind Notes, tombstones included (the
	// kernel adds the final decision's writes to it).
	NoteState       *domain.NoteSet `json:"-"`
	Memories        []MemoryRef     // pinned retrieve_memory hits
	Summary         string          // compaction summary replacing observations before CompactedBefore
	CompactedBefore int64
	CompactionEpoch int64

	// Ledger is the hypotheses the agent stated in earlier steps of this
	// run, merged by id, rebuilt from the stored decisions.
	Ledger []LedgerEntry `json:"ledger,omitempty"`
	// CalibrationNote is the measured calibration of the model's stated
	// confidence on earlier runs of this profile ("" when unknown).
	CalibrationNote string `json:"calibration_note,omitempty"`

	// Advisories are kernel notices for this step (budget, repeated calls,
	// stalled progress, calls of the last response that did not run).
	Advisories []string `json:"advisories,omitempty"`
	// Repair is the correction for the previous response of this step,
	// which the kernel could not use ("" on a first try).
	Repair string `json:"repair,omitempty"`
	// ForceConclude tells the model it must conclude now.
	ForceConclude bool `json:"force_conclude,omitempty"`
	// Calls are the run's earlier tool calls, for the kernel's loop guard
	// (not rendered).
	Calls []CallRecord `json:"-"`
	// RecalledMemories are memories returned by in-run memory searches;
	// their refs resolve like pinned memories (the content is in the
	// search observation).
	RecalledMemories []MemoryRef `json:"recalled_memories,omitempty"`
	// LoadedTools are tools the agent loaded with harness.load_tools.
	LoadedTools []string `json:"-"`
	// MoreTools are visible tools whose schemas are not sent this step;
	// the model loads them by name.
	MoreTools []ToolHint `json:"more_tools,omitempty"`
	// OnToolCall, when set, is called as each complete tool call arrives in
	// the model's stream (the kernel starts eligible read-only calls
	// early). It must not block.
	OnToolCall func(name string, args json.RawMessage) `json:"-"`
}

// ToolHint names a tool whose schema is not in the request.
type ToolHint struct {
	Name    string `json:"name"`
	Summary string `json:"summary,omitempty"`
}

// CallRecord is one earlier tool call of the run.
type CallRecord struct {
	Step       int64
	Key        string // tool name + canonical arguments
	Outcome    string
	ResultHash string // "" when the call produced no usable result
}

// LedgerEntry is one hypothesis of the run's ledger.
type LedgerEntry struct {
	ID         string  `json:"id"`
	Statement  string  `json:"statement"`
	Status     string  `json:"status"`
	Confidence float64 `json:"confidence,omitempty"`
	Since      int64   `json:"since"`   // step that introduced it
	Updated    int64   `json:"updated"` // step of the last change
}

// TenantKey partitions prompt caches by tenant (§33.3).
func (in ReasoningInput) TenantKey() string { return in.Call.TenantID }

type Strategy interface {
	Name() string
	Decide(ctx context.Context, in ReasoningInput) (domain.Decision, error)
}

// Validate enforces structural completeness before a decision can be committed.
func Validate(d domain.Decision) error {
	switch d.Kind {
	case domain.DecisionFinal:
		if strings.TrimSpace(d.Answer) == "" {
			return fmt.Errorf("final decision without answer")
		}
	case domain.DecisionTool:
		if d.Tool == nil || d.Tool.Name == "" {
			return fmt.Errorf("tool decision without tool call")
		}
		if len(d.Tool.Args) == 0 || !json.Valid(d.Tool.Args) {
			return fmt.Errorf("tool call arguments are not valid JSON")
		}
	default:
		return fmt.Errorf("unknown decision kind %q", d.Kind)
	}
	switch d.Intent {
	case "", domain.IntentQuestion, domain.IntentTask, domain.IntentClarification:
	default:
		return fmt.Errorf("unknown intent %q", d.Intent)
	}
	return nil
}

// Scripted returns decisions produced by a function; used by tests and for
// recorded-replay evaluation.
type Scripted struct {
	mu    sync.Mutex
	Fn    func(in ReasoningInput) (domain.Decision, error)
	calls int
}

func (s *Scripted) Name() string { return "scripted" }
func (s *Scripted) Decide(_ context.Context, in ReasoningInput) (domain.Decision, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	return s.Fn(in)
}
func (s *Scripted) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}
