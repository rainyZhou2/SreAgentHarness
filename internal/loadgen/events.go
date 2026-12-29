package loadgen

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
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
	if status != 200 && !(body != nil && status == 202) {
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

func (c *client) ingest(ctx context.Context, s *Sample) string {
	i := s.Index - s.Index%max(c.Repeat, 1)
	s.Event = c.Run + "-" + strconv.FormatInt(i, 10)
	at := c.scheduled(i).UTC()
	body, err := json.Marshal(map[string]any{"schema_version": 2, "event_id": s.Event, "source_id": c.Source, "type": c.Type, "subject_ref": c.Subject, "occurred_at": at, "observed_at": at, "confidence": 1})
	if err != nil {
		return "encode"
	}
	var r receipt
	var failure string
	s.Status, failure = c.exchange(ctx, "/api/events", body, &r)
	if failure != "" && failure != "async_not_applied" {
		return failure
	}
	modeFailure := failure
	if !key.MatchString(r.ID) || r.Duplicate != (s.Status == 200) {
		return "invalid_receipt"
	}
	now := time.Now()
	s.Admitted = &now
	s.Inbox, s.Duplicate = r.ID, r.Duplicate
	delay := 50 * time.Millisecond
	for {
		var check receipt
		if _, failure = c.exchange(ctx, "/api/events/"+r.ID, nil, &check); failure != "" {
			return "lookup_" + failure
		}
		if check.ID != r.ID || check.Envelope.Tenant != c.Tenant || check.Envelope.Event != s.Event || check.Envelope.Source != c.Source || r.Work != "" && r.Work != check.Work {
			return "wrong_receipt"
		}
		switch check.State {
		case "PROCESSED", "IGNORED":
			if check.Decision == "" || check.State == "PROCESSED" && check.Work == "" {
				return "missing_decision"
			}
			s.Work = check.Work
			return modeFailure
		case "NEW", "FAILED":
			if !pause(ctx, delay) {
				return "pending"
			}
			delay = min(delay*2, time.Second)
		case "DEAD":
			return "dead"
		default:
			return "unknown_state"
		}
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
