package trigger

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/flow"
)

// Event carries the operator-selected profile and rendered input across inbox retries.
type Event struct {
	ID        string             `json:"event_id"`
	DedupKey  string             `json:"dedup_key,omitempty"`
	Name      string             `json:"name"`
	TenantID  string             `json:"tenant_id"`
	ActorID   string             `json:"actor_id"`
	Profile   ProfileRef         `json:"profile"`
	Goal      string             `json:"goal"`
	Context   domain.GoalContext `json:"context"`
	Content   string             `json:"content,omitempty"`
	Scheduled bool               `json:"scheduled,omitempty"`
	Resolved  bool               `json:"resolved,omitempty"`
	AttachTo  string             `json:"attach_to,omitempty"`
}

type Inbox interface {
	IngestTrigger(context.Context, Event) (eventing.Record, bool, error)
	TriggerWork(ctx context.Context, tenantID, eventID string) (workID string, terminal bool, err error)
}

// Dedup is the shared deduplication window (PostgreSQL or SQLite).
type Dedup interface {
	ClaimTrigger(ctx context.Context, tenantID, key string, window time.Duration, extend bool) (domain.TriggerClaim, error)
	ReleaseTrigger(ctx context.Context, tenantID, key, claimID string) error
}

// Errors returned by Handle.
var (
	ErrUnknownTrigger = errors.New("unknown trigger")
	ErrSignature      = errors.New("invalid or missing signature")
	ErrMisconfigured  = errors.New("trigger is misconfigured")
	ErrPayload        = errors.New("payload must be a JSON value")
)

// Item outcomes.
const (
	ActionCreated     = "created"
	ActionQueued      = "queued"
	ActionDuplicate   = "deduplicated"
	ActionFiltered    = "filtered"
	ActionResolved    = "resolved"
	ActionIgnored     = "ignored"
	ActionRateLimited = "rate_limited"
	ActionError       = "error"
)

// MaxItems bounds the fan-out of one delivery.
const MaxItems = 100

// Result reports what happened to each event of a delivery.
type Result struct {
	Trigger string       `json:"trigger"`
	Items   []ItemResult `json:"items"`
}

type ItemResult struct {
	Index    int    `json:"index"`
	Action   string `json:"action"`
	InboxID  string `json:"inbox_id,omitempty"`
	WorkID   string `json:"work_id,omitempty"`
	RunID    string `json:"run_id,omitempty"`
	DedupKey string `json:"dedup_key,omitempty"`
	Hits     int    `json:"hits,omitempty"`
	Error    string `json:"error,omitempty"`
}

// Service evaluates triggers.
type Service struct {
	Inbox Inbox
	Dedup Dedup
	Log   *slog.Logger
	// Now is the clock (tests); default time.Now.
	Now func() time.Time

	triggers map[string]*compiled
	order    []string
	mu       sync.Mutex
	buckets  map[string]*bucket
}

// New validates the trigger configuration.
func New(cfgs []Config, inbox Inbox, dedup Dedup, log *slog.Logger) (*Service, error) {
	if log == nil {
		log = slog.Default()
	}
	s := &Service{Inbox: inbox, Dedup: dedup, Log: log, triggers: map[string]*compiled{}, buckets: map[string]*bucket{}}
	for _, c := range cfgs {
		t, err := compile(c)
		if err != nil {
			return nil, err
		}
		if _, dup := s.triggers[c.Name]; dup {
			return nil, fmt.Errorf("trigger %s is defined twice", c.Name)
		}
		s.triggers[c.Name] = t
		s.order = append(s.order, c.Name)
	}
	sort.Strings(s.order)
	return s, nil
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

// Info is the public view of a trigger (no secrets).
type Info struct {
	Name        string     `json:"name"`
	Description string     `json:"description,omitempty"`
	Disabled    bool       `json:"disabled,omitempty"`
	Kind        string     `json:"kind"` // webhook | schedule
	Profile     ProfileRef `json:"profile,omitempty"`
	Signed      bool       `json:"signed"`
	DedupWindow string     `json:"dedup_window"`
	Interval    string     `json:"interval,omitempty"`
}

// List returns the triggers visible to a tenant: unscoped ones and the
// tenant's own.
func (s *Service) List(tenantID string) []Info {
	out := make([]Info, 0, len(s.order))
	for _, name := range s.order {
		t := s.triggers[name]
		if t.Tenant != "" && t.Tenant != tenantID {
			continue
		}
		in := Info{Name: t.Name, Description: t.Description, Disabled: t.Disabled, Kind: "webhook", Profile: t.Profile,
			Signed: t.SecretEnv != "", DedupWindow: t.dedupWindow.String()}
		if t.Schedule != nil {
			in.Kind, in.Interval = "schedule", t.Schedule.Interval.D().String()
		}
		out = append(out, in)
	}
	return out
}

// Handle processes one webhook delivery for the caller's tenant.
func (s *Service) Handle(ctx context.Context, tenantID, actorID, name string, body []byte, headers http.Header) (Result, error) {
	t, ok := s.triggers[name]
	if !ok || t.Disabled || t.Schedule != nil || (t.Tenant != "" && t.Tenant != tenantID) {
		// A trigger scoped to another tenant does not exist for the caller.
		return Result{}, ErrUnknownTrigger
	}
	res := Result{Trigger: name}
	if t.SecretEnv != "" {
		secret := os.Getenv(t.SecretEnv)
		if secret == "" {
			return res, fmt.Errorf("%w: %s is not set", ErrMisconfigured, t.SecretEnv)
		}
		if !validSignature(secret, body, headers.Get("X-Harness-Signature")) {
			return res, ErrSignature
		}
	}
	var payload any
	if err := json.Unmarshal(body, &payload); err != nil {
		return res, ErrPayload
	}
	now := s.now()
	base := map[string]any{"payload": payload, "headers": safeHeaders(headers), "trigger": name,
		"now": now.Format(time.RFC3339)}
	items := []any{payload}
	if t.items != nil {
		v, err := t.items.Eval(base)
		if err != nil {
			return res, fmt.Errorf("%w: items: %v", ErrPayload, err)
		}
		list, ok := v.([]any)
		if !ok {
			if v == nil {
				list = nil
			} else {
				list = []any{v}
			}
		}
		items = list
	}
	if len(items) > MaxItems {
		return res, fmt.Errorf("%w: %d events in one delivery, limit is %d", ErrPayload, len(items), MaxItems)
	}
	for i, item := range items {
		ictx := make(map[string]any, len(base)+1)
		for k, v := range base {
			ictx[k] = v
		}
		ictx["item"] = item
		r := s.handleItem(ctx, t, tenantID, actorID, ictx, item, now)
		r.Index = i
		res.Items = append(res.Items, r)
	}
	return res, nil
}

func (s *Service) handleItem(ctx context.Context, t *compiled, tenantID, actorID string, ictx map[string]any, item any, now time.Time) ItemResult {
	if t.filter != nil {
		v, err := t.filter.Eval(ictx)
		if err != nil {
			return ItemResult{Action: ActionError, Error: "filter: " + err.Error()}
		}
		if !flow.Truthy(v) {
			return ItemResult{Action: ActionFiltered}
		}
	}
	var resolved bool
	if t.resolve != nil {
		v, err := t.resolve.Eval(ictx)
		if err != nil {
			return ItemResult{Action: ActionError, Error: "resolve: " + err.Error()}
		}
		resolved = flow.Truthy(v)
	}
	ev, err := render(t, ictx, now)
	if err != nil {
		return ItemResult{Action: ActionError, Error: err.Error()}
	}
	in := Event{Name: t.Name, TenantID: tenantID, ActorID: actorID, Goal: ev.goal, Profile: t.Profile,
		Context: ev.ctx, Content: evidenceText(item), Resolved: resolved}
	if t.Dedup.Disabled {
		if resolved {
			return ItemResult{Action: ActionIgnored}
		}
		if !s.allow(tenantID, t, now) {
			return ItemResult{Action: ActionRateLimited}
		}
		in.ID = "trigger:" + cpkit.NewID()
		return s.submit(ctx, in, ItemResult{})
	}
	return s.dedupItem(ctx, t, in, t.Name+":"+ev.fingerprint, now)
}

func (s *Service) dedupItem(ctx context.Context, t *compiled, in Event, key string, now time.Time) ItemResult {
	out := ItemResult{DedupKey: key}
	for attempt := 0; attempt < 2; attempt++ {
		claim, err := s.Dedup.ClaimTrigger(ctx, in.TenantID, key, t.dedupWindow, t.Dedup.ExtendOnHit)
		if err != nil {
			return s.failed(in, out, "dedup", err)
		}
		out.Hits = claim.Hits
		if claim.RunID != "" {
			// A pre-upgrade occurrence remains reserved until its original expiry.
			out.Action, out.RunID = ActionDuplicate, claim.RunID
			if in.Resolved {
				out.Action = ActionIgnored
			}
			return out
		}
		in.ID = "trigger:" + claim.ID
		if !claim.Fresh {
			workID, closed, err := s.Inbox.TriggerWork(ctx, in.TenantID, in.ID)
			if err != nil {
				return s.failed(in, out, "lookup", err)
			}
			if closed {
				if err := s.Dedup.ReleaseTrigger(ctx, in.TenantID, key, claim.ID); err != nil {
					return s.failed(in, out, "release", err)
				}
				if in.Resolved {
					out.Action, out.WorkID = ActionIgnored, workID
					return out
				}
				continue
			}
			if workID != "" {
				in.AttachTo = workID
				in.ID += ":" + shortHash(strconv.FormatBool(in.Resolved)+"|"+in.Content)
				return s.submit(ctx, in, out)
			}
		}
		if in.Resolved || !s.allow(in.TenantID, t, now) {
			if claim.Fresh {
				if err := s.Dedup.ReleaseTrigger(ctx, in.TenantID, key, claim.ID); err != nil {
					return s.failed(in, out, "release", err)
				}
			}
			out.Action = ActionRateLimited
			if in.Resolved {
				out.Action = ActionIgnored
			}
			return out
		}
		// Keep the claim across an ambiguous insert failure. A retry reuses
		// the same inbox and Work keys even if the first insert committed.
		return s.submit(ctx, in, out)
	}
	return s.failed(in, out, "dedup", errors.New("concurrent occurrence rollover"))
}

func (s *Service) failed(in Event, out ItemResult, op string, err error) ItemResult {
	s.Log.Warn("trigger delivery failed", "trigger", in.Name, "tenant", in.TenantID, "operation", op, "err", err)
	out.Action, out.Error = ActionError, op+" failed"
	return out
}

func (s *Service) submit(ctx context.Context, in Event, out ItemResult) ItemResult {
	in.DedupKey = out.DedupKey
	rec, created, err := s.Inbox.IngestTrigger(ctx, in)
	if err != nil {
		return s.failed(in, out, "ingest", err)
	}
	out.InboxID, out.WorkID = rec.InboxID, rec.WorkID
	switch rec.State {
	case eventing.StateNew, eventing.StateFailed:
		out.Action = ActionQueued
	case eventing.StateIgnored:
		out.Action = ActionIgnored
	case eventing.StateProcessed:
		switch {
		case in.Resolved:
			out.Action = ActionResolved
		case in.AttachTo != "" || !created:
			out.Action = ActionDuplicate
		default:
			out.Action = ActionCreated
		}
	default:
		return s.failed(in, out, "process", errors.New("inbox event requires repair"))
	}
	return out
}

// event is a rendered trigger event.
type event struct {
	goal        string
	fingerprint string
	ctx         domain.GoalContext
}

func render(t *compiled, ictx map[string]any, now time.Time) (event, error) {
	str := func(field, tpl string) (string, error) {
		if tpl == "" {
			return "", nil
		}
		v, err := flow.Interpolate(tpl, ictx)
		if err != nil {
			return "", fmt.Errorf("%s: %w", field, err)
		}
		return strings.TrimSpace(flow.Stringify(v)), nil
	}
	var ev event
	var err error
	if ev.goal, err = str("goal", t.Goal); err != nil {
		return ev, err
	}
	if ev.goal == "" {
		return ev, fmt.Errorf("goal rendered empty")
	}
	if len(ev.goal) > 8000 {
		ev.goal = cpkit.Truncate(ev.goal, 8000)
	}
	fp := ev.goal
	if t.Fingerprint != "" {
		if fp, err = str("fingerprint", t.Fingerprint); err != nil {
			return ev, err
		}
		if fp == "" {
			fp = ev.goal
		}
	}
	ev.fingerprint = shortHash(fp)
	gc := domain.GoalContext{ReceivedAt: now, Source: "trigger:" + t.Name, Mode: t.Mode}
	for _, tpl := range t.Services {
		v, err := str("services", tpl)
		if err != nil {
			return ev, err
		}
		gc.Services = append(gc.Services, v)
	}
	gc.Services = domain.NormalizeServices(gc.Services)
	if gc.Incident, err = str("incident", t.Incident); err != nil {
		return ev, err
	}
	if len(t.Labels) > 0 {
		gc.Labels = map[string]string{}
		for k, tpl := range t.Labels {
			v, err := str("labels."+k, tpl)
			if err != nil {
				return ev, err
			}
			if v != "" {
				gc.Labels[k] = v
			}
		}
	}
	if w := t.Window; w != nil {
		startS, err := str("window.start", w.Start)
		if err != nil {
			return ev, err
		}
		endS, err := str("window.end", w.End)
		if err != nil {
			return ev, err
		}
		start, okStart := parseTime(startS)
		end, okEnd := parseTime(endS)
		lookback := w.Lookback.D()
		switch {
		case okStart && lookback > 0:
			// Look back from the event start so the window covers the lead-up.
			win := &domain.TimeWindow{Start: start.Add(-lookback)}
			if okEnd && end.After(start) {
				win.End = end
			}
			gc.Window = win
		case okStart:
			win := &domain.TimeWindow{Start: start}
			if okEnd && end.After(start) {
				win.End = end
			}
			gc.Window = win
		case lookback > 0:
			gc.Window = &domain.TimeWindow{Start: now.Add(-lookback)}
		}
	}
	ev.ctx = gc
	return ev, nil
}

// parseTime accepts RFC 3339 and unix seconds or milliseconds.
func parseTime(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" || strings.HasPrefix(s, "0001-01-01") {
		return time.Time{}, false
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC(), true
	}
	if n, err := strconv.ParseFloat(s, 64); err == nil && n > 0 {
		if n > 1e12 {
			return time.UnixMilli(int64(n)).UTC(), true
		}
		return time.Unix(int64(n), 0).UTC(), true
	}
	return time.Time{}, false
}

// evidenceText bounds the untrusted event summary.
func evidenceText(item any) string {
	b, err := json.Marshal(item)
	if err != nil {
		return fmt.Sprint(item)
	}
	const max = 4000
	if len(b) > max {
		return cpkit.Truncate(string(b), max)
	}
	return string(b)
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:16])
}

// validSignature checks "sha256=<hex>" HMAC-SHA256 over the raw body.
func validSignature(secret string, body []byte, header string) bool {
	sig, ok := strings.CutPrefix(strings.TrimSpace(header), "sha256=")
	if !ok {
		return false
	}
	got, err := hex.DecodeString(sig)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hmac.Equal(got, mac.Sum(nil))
}

// Sign returns the X-Harness-Signature value for body (for senders/tests).
func Sign(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// safeHeaders exposes request headers to expressions, minus credentials.
func safeHeaders(h http.Header) map[string]any {
	out := map[string]any{}
	for k, v := range h {
		lk := strings.ToLower(k)
		switch lk {
		case "authorization", "cookie", "x-harness-signature", "proxy-authorization":
			continue
		}
		if len(v) > 0 {
			out[lk] = v[0]
		}
	}
	return out
}

// ---------- rate limiting ----------

type bucket struct {
	tokens float64
	last   time.Time
}

// allow takes one token from the (tenant, trigger) bucket.
func (s *Service) allow(tenantID string, t *compiled, now time.Time) bool {
	rate := t.RateLimit.PerMinute
	if rate <= 0 {
		return true
	}
	burst := float64(t.RateLimit.Burst)
	if burst < 1 {
		burst = max(1, rate)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	k := tenantID + "\x00" + t.Name
	b, ok := s.buckets[k]
	if !ok {
		b = &bucket{tokens: burst, last: now}
		s.buckets[k] = b
	}
	if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens = min(burst, b.tokens+elapsed.Minutes()*rate)
		b.last = now
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
