package eventing

import (
	"errors"
	"slices"
	"time"

	"go-sre-harness/internal/cpkit"
)

var (
	ErrConflict    = errors.New("event id already identifies different content")
	ErrOverloaded  = errors.New("event intake limit exceeded")
	ErrRuleChanged = errors.New("event routing rule changed after acceptance")
)

type IntakeLimits struct {
	MaxPending     int   `json:"max_pending,omitempty"`
	PerSecond      int   `json:"per_second,omitempty"`
	BytesPerSecond int64 `json:"bytes_per_second,omitempty"`
	MaxConcurrent  int   `json:"max_concurrent,omitempty"`
}

func (l IntakeLimits) Validate() error {
	if l.MaxPending < 0 || l.MaxPending > 10000000 || l.PerSecond < 0 || l.BytesPerSecond < 0 || l.MaxConcurrent < 0 || l.MaxConcurrent > 256 {
		return invalid("intake limits must be non-negative, max_pending <= 10000000 and max_concurrent <= 256")
	}
	return nil
}

type InboxPolicy struct {
	CompressPayloads bool         `json:"compress_payloads,omitempty"`
	CorrelationBatch int          `json:"correlation_batch,omitempty"`
	AsyncSources     []string     `json:"async_sources,omitempty"`
	Async            bool         `json:"async,omitempty"`
	Tenant           IntakeLimits `json:"tenant,omitempty"`
	Workers          int          `json:"workers,omitempty"`
	OffloadBytes     int          `json:"offload_bytes,omitempty"`
}

func (p InboxPolicy) Validate() error {
	if p.CorrelationBatch < 0 || p.CorrelationBatch > MaxCorrelationBatch {
		return invalid("correlation_batch must be in [0,%d]", MaxCorrelationBatch)
	}
	if p.Workers < 0 || p.Workers > 32 || p.OffloadBytes < 0 || p.OffloadBytes > MaxPayloadBytes {
		return invalid("workers must be in [0,32] and offload_bytes in [0,1048576]")
	}
	if err := ValidateWindowSources(p.AsyncSources); err != nil {
		return err
	}
	return p.Tenant.Validate()
}

func (p InboxPolicy) AllowsAsync(source string) bool {
	return p.Async && (len(p.AsyncSources) == 0 || slices.Contains(p.AsyncSources, source))
}

// Observations, delivery traces and inferred times can differ between redeliveries.
func (e Envelope) CanonicalDigest() (string, error) {
	e.ReceivedAt, e.ObservedAt, e.TraceID = time.Time{}, time.Time{}, ""
	if e.OccurredAtInferred {
		e.OccurredAt = time.Time{}
	}
	if len(e.Payload) > 0 {
		e.PayloadHash = ""
	}
	digest, err := cpkit.Hash(e)
	if err != nil {
		return "", err
	}
	return "v1:" + digest, nil
}

const UnmatchedVersion = "none"

func (rt *Router) VersionFor(e Envelope) string {
	if e.Trigger {
		return "trigger"
	}
	if rule, ok := rt.Route(&e); ok {
		return rule.Version()
	}
	return UnmatchedVersion
}

const (
	MaxBatch            = 64
	MaxCorrelationBatch = 256
)

func (p InboxPolicy) CorrelationLimit() int {
	if p.CorrelationBatch == 0 {
		return MaxBatch
	}
	return p.CorrelationBatch
}

type Admission struct {
	Record  Record
	Created bool
	Err     error
}
