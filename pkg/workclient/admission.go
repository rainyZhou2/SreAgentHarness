package workclient

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"syscall"
	"time"
)

// Only Work creation and event ingestion reconcile lost acknowledgements
// against a durable identity. Other commands may have version preconditions.
func (c *Client) admit(ctx context.Context, path string, headers map[string]string, payload, result any, keyed bool) error {
	if !keyed {
		_, err := c.do(ctx, http.MethodPost, path, headers, payload, result)
		return err
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	// A writer election can overlap withdrawal and replacement of API endpoints.
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	delay := 200 * time.Millisecond
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		request, stop := context.WithTimeout(ctx, 12*time.Second)
		_, err := c.do(request, http.MethodPost, path, headers, json.RawMessage(body), result)
		stop()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt >= 64 || !retryAdmission(err) {
			return err
		}
		timer := time.NewTimer(delay/2 + rand.N(delay/2))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, 5*time.Second)
	}
}

func retryAdmission(err error) bool {
	var e *Error
	if errors.As(err, &e) {
		if e.Status != http.StatusServiceUnavailable {
			return e.Status == http.StatusBadGateway || e.Status == http.StatusGatewayTimeout
		}
		switch e.Code {
		case "admission_unavailable", "authorization_unavailable", "timeout", http.StatusText(e.Status):
			return true
		}
		return false
	}
	var n net.Error
	return errors.As(err, &n) && n.Timeout() || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.EHOSTUNREACH) || errors.Is(err, syscall.ENETUNREACH)
}
