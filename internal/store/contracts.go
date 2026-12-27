package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/domain"
)

var ErrPageCursor = errors.New("invalid or incompatible page cursor")

type tenantKey struct{}

func WithTenant(ctx context.Context, tenant string) context.Context {
	return context.WithValue(ctx, tenantKey{}, tenant)
}

func Tenant(ctx context.Context) string {
	tenant, _ := ctx.Value(tenantKey{}).(string)
	return tenant
}

type Checkpoint struct {
	ID                   string    `json:"id"`
	RunID                string    `json:"run_id"`
	LastCommittedStepSeq int64     `json:"last_committed_step_seq"`
	LastEventSeq         int64     `json:"last_event_seq"`
	ProfileID            string    `json:"profile_id"`
	ProfileVersion       int64     `json:"profile_version"`
	ContextSnapshotID    *string   `json:"context_snapshot_id,omitempty"`
	MessageCursor        *int64    `json:"message_cursor,omitempty"`
	CompactionEpoch      int64     `json:"compaction_epoch"`
	ManifestRef          string    `json:"manifest_ref"`
	ManifestHash         string    `json:"manifest_hash"`
	Replayable           bool      `json:"replayable"`
	CreatedAt            time.Time `json:"created_at"`
}

type ForkRunRequest struct {
	TenantID       string
	SourceRunID    string
	CheckpointID   string // empty = latest checkpoint of the source run
	IdempotencyKey string
	ActorID        string
	ProfileVersion int64 // 0 = checkpoint's version
}

type OutputRevision struct {
	Revision            int     `json:"revision"`
	OutputRef           string  `json:"output_ref"`
	Source              string  `json:"source"`
	CommandID           *string `json:"command_id,omitempty"`
	Reason              *string `json:"reason,omitempty"`
	SideEffectsReverted bool    `json:"side_effects_reverted"`
}

type SessionSummary struct {
	domain.Session
	LastActivityAt time.Time `json:"last_activity_at"`
	Turns          int64     `json:"turns"`
	ActiveTurns    int64     `json:"active_turns"`
	LatestRunID    string    `json:"latest_run_id,omitempty"`
}

type SessionFilter struct {
	Status string // ACTIVE (default) or ARCHIVED
	Query  string // case-insensitive substring of the title
	Limit  int
	// CreatedBy limits the list to one user's sessions ("" lists the tenant's).
	CreatedBy string
}

type PendingApproval struct {
	domain.ApprovalRequest
	RunID        string  `json:"run_id"`
	SessionID    *string `json:"session_id,omitempty"`
	SessionTitle *string `json:"session_title,omitempty"`
	InitiatorID  *string `json:"initiator_id,omitempty"`
}

type EventSinkStatus struct {
	SinkID     string     `json:"sink_id"`
	Owner      *string    `json:"owner,omitempty"`
	LeaseUntil *time.Time `json:"lease_until,omitempty"`
	Delivered  int64      `json:"delivered"`
	Skipped    int64      `json:"skipped"`
	UpdatedAt  time.Time  `json:"updated_at"`
}

type ProfileVersion struct {
	ProfileID string          `json:"profile_id"`
	Version   int64           `json:"version"`
	Status    string          `json:"status"`
	SpecHash  string          `json:"spec_hash"`
	Spec      json.RawMessage `json:"spec"`
	CreatedAt time.Time       `json:"created_at"`
}

type MemoryFilter struct {
	Status  string
	Scope   string
	ScopeID string
	Query   string
	Limit   int
}

type ExperienceView struct {
	ID           string    `json:"id"`
	RunID        string    `json:"run_id"`
	Outcome      string    `json:"outcome"`
	LessonsRef   string    `json:"lessons_ref"`
	QualityState string    `json:"quality_state"`
	CreatedAt    time.Time `json:"created_at"`
}

type IncidentEvent struct {
	Version   int64           `json:"version"`
	EventType string          `json:"event_type"`
	RunID     *string         `json:"run_id,omitempty"`
	StepID    *string         `json:"step_id,omitempty"`
	ActorType string          `json:"actor_type"`
	ActorID   *string         `json:"actor_id,omitempty"`
	Payload   json.RawMessage `json:"payload"`
	Trust     string          `json:"trust"`
	CreatedAt time.Time       `json:"created_at"`
}

type ModelRequestView struct {
	ID          string             `json:"id"`
	StepID      string             `json:"step_id"`
	ModelAlias  string             `json:"model_alias"`
	Status      string             `json:"status"`
	ErrorCode   *string            `json:"error_code,omitempty"`
	ManifestRef string             `json:"manifest_ref"`
	RequestHash string             `json:"request_hash"`
	ResponseRef *string            `json:"response_ref,omitempty"`
	CreatedAt   time.Time          `json:"created_at"`
	FinishedAt  *time.Time         `json:"finished_at,omitempty"`
	Attempts    []ModelAttemptView `json:"attempts"`
}

type ModelAttemptView struct {
	ID           string  `json:"id"`
	AttemptNo    int     `json:"attempt_no"`
	EndpointID   string  `json:"endpoint_id"`
	Model        string  `json:"model"`
	Status       string  `json:"status"`
	FinishReason *string `json:"finish_reason,omitempty"`
	ErrorCode    *string `json:"error_code,omitempty"`
	TTFTms       *int64  `json:"ttft_ms,omitempty"`
	UsageState   *string `json:"usage_state,omitempty"`
	InputTokens  *int64  `json:"input_tokens,omitempty"`
	OutputTokens *int64  `json:"output_tokens,omitempty"`
	CachedTokens *int64  `json:"cached_input_tokens,omitempty"`
	CostMicros   *int64  `json:"cost_micros,omitempty"`
}

type CostSummary struct {
	Requests          int64            `json:"model_requests"`
	Attempts          int64            `json:"attempts"`
	InputTokens       int64            `json:"input_tokens"`
	OutputTokens      int64            `json:"output_tokens"`
	CachedInputTokens int64            `json:"cached_input_tokens"`
	CostMicros        int64            `json:"cost_micros"`
	CostUSD           float64          `json:"cost_usd"`
	UnknownUsage      int64            `json:"attempts_with_unknown_usage"`
	ByModel           map[string]int64 `json:"cost_micros_by_model"`
}

type SegmentView struct {
	ModelRequestID string    `json:"model_request_id"`
	No             int       `json:"segment_no"`
	FirstSeq       int64     `json:"first_delta_seq"`
	LastSeq        int64     `json:"last_delta_seq"`
	Ref            string    `json:"segment_ref"`
	ExpiresAt      time.Time `json:"expires_at"`
}

type AuditEntry struct {
	TenantID     string         `json:"tenant_id"`
	ActorType    string         `json:"actor_type"` // user | service | system
	ActorID      string         `json:"actor_id"`
	Action       string         `json:"action"`
	ResourceType string         `json:"resource_type"`
	ResourceID   string         `json:"resource_id,omitempty"`
	Outcome      string         `json:"outcome"` // allowed | denied | applied | rejected
	Details      map[string]any `json:"details,omitempty"`
	TraceID      string         `json:"trace_id,omitempty"`
	OccurredAt   time.Time      `json:"occurred_at"`
}

type RoleBinding struct {
	PrincipalID string    `json:"principal_id"`
	Role        auth.Role `json:"role"`
	CreatedBy   string    `json:"created_by"`
	CreatedAt   time.Time `json:"created_at"`
}

type RevocationEvent struct {
	ID        string    `json:"id"`
	Scope     string    `json:"scope"`
	ScopeID   string    `json:"scope_id"`
	Version   int64     `json:"version"`
	ActorID   string    `json:"actor_id"`
	Reason    string    `json:"reason"`
	CreatedAt time.Time `json:"created_at"`
}
