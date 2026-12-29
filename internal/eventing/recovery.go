package eventing

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrSourceFenced         = errors.New("source checkpoint lease fenced")
	ErrInvalidCheckpoint    = errors.New("invalid source checkpoint")
	ErrInvalidReconcilePage = errors.New("invalid source reconcile page")
)

type SourceCheckpoint struct {
	TenantID     string
	Source       string
	Cursor       string
	Owner        string
	FencingToken int64
	LeaseUntil   *time.Time
	NextRetryAt  *time.Time
	LastError    string
	UpdatedAt    time.Time
}

type SourceReconcileRequest struct {
	TenantID string
	Source   string
	Cursor   string
	Limit    int
}

type SourceReconcilePage struct {
	EventIDs      []string      `json:"event_ids,omitempty"`
	Events        []Envelope    `json:"events"`
	NextCursor    string        `json:"next_cursor"`
	HighWatermark bool          `json:"high_watermark"`
	ClosedWindow  *ClosedWindow `json:"closed_window,omitempty"`
}

type SourceReconciler interface {
	Reconcile(ctx context.Context, req SourceReconcileRequest) (SourceReconcilePage, error)
}

// ClosedWindow attests that the consumed cursor prefix contains every event in the interval for this tenant and source.
type ClosedWindow struct {
	From      time.Time `json:"from"`
	Through   time.Time `json:"through"`
	Authority string    `json:"-"`
}

func (w ClosedWindow) ValidAt(now time.Time) bool {
	return !w.From.IsZero() && !w.Through.Before(w.From) && !w.Through.After(now) && !w.From.Before(now.Add(-MaxEventAge))
}

type WindowQuery struct {
	TenantID    string
	EventType   string
	SubjectRef  string
	Sources     []string
	Authorities map[string]string
	At          time.Time
	Window      time.Duration
	Freshness   time.Duration
	AllowLag    bool
}

type WindowCount struct {
	Count    int
	Complete bool
	Window   ClosedWindow
}

func ValidateWindowSources(sources []string) error {
	if len(sources) > 16 {
		return errors.New("at most 16 event sources are allowed")
	}
	seen := make(map[string]bool, len(sources))
	for _, source := range sources {
		if !sourceRe.MatchString(source) || seen[source] {
			return errors.New("invalid or duplicate event source")
		}
		seen[source] = true
	}
	return nil
}

func ValidateSourceCheckpoint(cursor string) error {
	if len(cursor) > 4096 || !utf8.ValidString(cursor) || strings.ContainsRune(cursor, '\x00') {
		return ErrInvalidCheckpoint
	}
	return nil
}
