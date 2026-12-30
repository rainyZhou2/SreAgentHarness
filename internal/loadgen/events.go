package loadgen

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

func (c *client) request(ctx context.Context, path string, body []byte, after int64) (*http.Response, error) {
	method := http.MethodGet
	if body != nil {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, c.Target+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		if c.Async {
			req.Header.Set("Prefer", "respond-async")
		}
		if c.sourceKey != "" {
			signature := hmac.New(sha256.New, []byte(c.sourceKey))
			signature.Write(body)
			req.Header.Set("X-Harness-Signature", "sha256="+hex.EncodeToString(signature.Sum(nil)))
		}
	}
	if after >= 0 {
		req.Header.Set("Last-Event-ID", strconv.FormatInt(after, 10))
		req.Header.Set("Accept", "text/event-stream")
	}
	return c.http.Do(req)
}

func (c *client) exchange(ctx context.Context, path string, body []byte, v any) (int, string) {
	resp, err := c.request(ctx, path, body, -1)
	if err != nil {
		return 0, "transport"
	}
	defer resp.Body.Close()
	status := resp.StatusCode
	if status != 200 && !(body != nil && (status == 202 || c.BatchSize > 1 && status == 207)) {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return status, "http_" + strconv.Itoa(status)
	}
	const limit = 8 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(raw) > limit || json.Unmarshal(raw, v) != nil {
		return status, "invalid_response"
	}
	if body != nil && c.Async && resp.Header.Get("Preference-Applied") != "respond-async" {
		return status, "async_not_applied"
	}
	return status, ""
}

type receipt struct {
	Event     string `json:"event_id"`
	Status    int    `json:"status"`
	ID        string `json:"inbox_id"`
	State     string `json:"state"`
	Duplicate bool   `json:"duplicate"`
	Decision  string `json:"decision"`
	Work      string `json:"work_id"`
	Envelope  struct {
		Tenant string `json:"tenant_id"`
		Event  string `json:"event_id"`
		Source string `json:"source"`
	} `json:"envelope"`
}

type receiptList struct {
	Items []receipt `json:"items"`
}

type plannedEvent struct {
	id, subject string
	first       int64
}

func (c Config) event(i int64) plannedEvent {
	repeat := max(c.Repeat, 1)
	first, unique := i-i%repeat, i/repeat
	if n := c.RedeliverEvery; n > 0 {
		unique = i - (i+1)/(n+1)
		if i%(n+1) == n {
			first--
		}
	}
	subject := c.Subject
	if c.SubjectSpan > 0 {
		subject += "/" + strconv.FormatInt(unique/c.SubjectSpan, 10)
	}
	return plannedEvent{id: c.Run + "-" + strconv.FormatInt(first, 10), subject: subject, first: first}
}

func (c Config) encodeEvent(e plannedEvent, at time.Time) ([]byte, error) {
	data := struct {
		Schema     int       `json:"schema_version"`
		Event      string    `json:"event_id"`
		Source     string    `json:"source_id"`
		Type       string    `json:"type"`
		Subject    string    `json:"subject_ref"`
		Occurred   time.Time `json:"occurred_at"`
		Observed   time.Time `json:"observed_at"`
		Confidence int       `json:"confidence"`
	}{2, e.id, c.Source, c.Type, e.subject, at, at, 1}
	body, err := json.Marshal(data)
	if err != nil || c.EventBytes == 0 {
		return body, err
	}
	const prefix = `,"payload":{"pad":"`
	const suffix = `"}}`
	pad := c.EventBytes - (len(body) - 1 + len(prefix) + len(suffix))
	if pad < 0 {
		return nil, errors.New("event-bytes is too small for this workload")
	}
	body = append(body[:len(body)-1], prefix...)
	body = append(body, strings.Repeat("x", pad)...)
	return append(body, suffix...), nil
}

func (c *client) submit(ctx context.Context, group []Sample) (int, []receipt, string) {
	var body []byte
	if c.BatchSize > 1 {
		body = make([]byte, 1, (c.EventBytes+1)*len(group)+1)
		body[0] = '['
	}
	for i := range group {
		s := &group[i]
		e := c.event(s.Index)
		s.Event = e.id
		item, err := c.encodeEvent(e, c.scheduled(e.first).UTC())
		if err != nil {
			return 0, nil, "encode"
		}
		if c.BatchSize <= 1 {
			var r receipt
			status, failure := c.exchange(ctx, "/api/events", item, &r)
			r.Status = status
			return status, []receipt{r}, failure
		}
		if i > 0 {
			body = append(body, ',')
		}
		body = append(body, item...)
	}
	var reply receiptList
	status, failure := c.exchange(ctx, "/api/events?batch=1", append(body, ']'), &reply)
	return status, reply.Items, failure
}

func (c *client) ingest(ctx context.Context, group []Sample) {
	var written atomic.Pointer[time.Time]
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteRequest: func(info httptrace.WroteRequestInfo) {
		if info.Err == nil {
			at := time.Now()
			written.CompareAndSwap(nil, &at)
		}
	}})
	status, items, failure := c.submit(ctx, group)
	now := time.Now()
	group[0].RequestSize = len(group)
	group[0].RequestStatus = status
	for i := range group {
		s := &group[i]
		s.Written = written.Load()
		s.Failure, s.Status = failure, status
		if failure != "" && failure != "async_not_applied" {
			finish(ctx, s)
			continue
		}
		if len(items) != len(group) || c.BatchSize > 1 && items[i].Event != s.Event {
			s.Failure = "invalid_receipt"
			finish(ctx, s)
			continue
		}
		r := items[i]
		s.Status = r.Status
		if r.Status != 200 && r.Status != 202 {
			s.Failure = "item_" + strconv.Itoa(r.Status)
			finish(ctx, s)
			continue
		}
		if !key.MatchString(r.ID) || r.Duplicate != (s.Status == 200) {
			s.Failure = "invalid_receipt"
			finish(ctx, s)
			continue
		}
		s.Admitted = &now
		s.Inbox, s.Duplicate, s.Work = r.ID, r.Duplicate, r.Work
	}
}

func (c *client) lookup(ctx context.Context, pending []*Sample) ([]receipt, string) {
	if c.BatchSize <= 1 {
		var r receipt
		_, failure := c.exchange(ctx, "/api/events/"+pending[0].Inbox, nil, &r)
		return []receipt{r}, failure
	}
	ids := make([]string, len(pending))
	for i, s := range pending {
		ids[i] = s.Inbox
	}
	var reply receiptList
	_, failure := c.exchange(ctx, "/api/events?ids="+strings.Join(ids, ","), nil, &reply)
	if failure == "" && len(reply.Items) != len(pending) {
		failure = "invalid_response"
	}
	return reply.Items, failure
}

func (c *client) checkReceipt(s *Sample, check receipt) string {
	if check.ID != s.Inbox || check.Envelope.Tenant != c.Tenant || check.Envelope.Event != s.Event || check.Envelope.Source != c.Source || s.Work != "" && s.Work != check.Work {
		return "wrong_receipt"
	}
	switch check.State {
	case "PROCESSED", "IGNORED":
		if check.Decision == "" || check.State == "PROCESSED" && check.Work == "" {
			return "missing_decision"
		}
		s.Work, s.Decision = check.Work, check.Decision
		if c.ExpectWork && check.State != "PROCESSED" {
			return "expected_work"
		}
		return s.Failure
	case "NEW", "FAILED":
		return "pending"
	case "DEAD":
		return "dead"
	default:
		return "unknown_state"
	}
}

func (c *client) verify(ctx context.Context, group []Sample) {
	pending := make([]*Sample, len(group))
	for i := range group {
		pending[i] = &group[i]
	}
	backoff := 50 * time.Millisecond
	var wait time.Duration
	if c.Async {
		wait = time.Until(group[0].Admitted.Add(min(backoff, c.Timeout/10)))
	}
	for len(pending) > 0 {
		if !pause(ctx, wait) {
			for _, s := range pending {
				s.Failure = "pending"
				finish(ctx, s)
			}
			return
		}
		items, failure := c.lookup(ctx, pending)
		next := pending[:0]
		for i, s := range pending {
			if failure != "" {
				s.Failure = "lookup_" + failure
			} else {
				result := c.checkReceipt(s, items[i])
				if result == "pending" {
					next = append(next, s)
					continue
				}
				s.Failure = result
			}
			finish(ctx, s)
		}
		pending = next
		wait, backoff = backoff, min(backoff*2, time.Second)
	}
}

func pause(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
