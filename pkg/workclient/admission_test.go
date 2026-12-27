package workclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestAdmissionSurvivesEndpointWithdrawal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var attempts int
		c := New("http://service", "")
		c.HTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			attempts++
			if r.Header.Get("Idempotency-Key") != "original" {
				t.Fatal("lost request identity")
			}
			if time.Since(start) < 75*time.Second {
				return nil, syscall.ECONNREFUSED
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"id":"original-work"}`))}, nil
		})
		got, err := c.CreateWork(t.Context(), "original", CreateWork{})
		if err != nil || got.ID != "original-work" || attempts > 64 {
			t.Fatal(got.ID, attempts, err)
		}
	})
}

func TestAdmissionServerTimeoutIsBounded(t *testing.T) {
	for _, timeout := range []time.Duration{2 * time.Second, 3 * time.Minute} {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			c := New("http://service", "")
			c.HTTP.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader(`{"error":"timeout"}`))}, nil
			})
			_, err := c.CreateWork(ctx, "key", CreateWork{})
			if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != min(timeout, 2*time.Minute) {
				t.Fatalf("elapsed %s, got %v", time.Since(start), err)
			}
		})
	}
}

func TestAdmissionRoleLookupOutage(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
		retry  bool
	}{
		{503, "authorization_unavailable", true},
		{503, "access_disabled", false},
		{401, "unauthenticated", false},
		{403, "forbidden", false},
	} {
		if got := retryAdmission(&Error{Status: tc.status, Code: tc.code}); got != tc.retry {
			t.Fatalf("retry %d %s = %t", tc.status, tc.code, got)
		}
	}
}

func TestRetryAdmissionWithOriginalIdentity(t *testing.T) {
	for _, path := range []string{"/api/works", "/api/events"} {
		t.Run(path, func(t *testing.T) {
			var attempts atomic.Int32
			var first string
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, err := io.ReadAll(r.Body)
				if err != nil || r.URL.Path != path || path == "/api/works" && r.Header.Get("Idempotency-Key") != "orig" {
					t.Error("request identity")
				}
				if attempts.Add(1) == 1 {
					first = string(b)
					w.WriteHeader(http.StatusServiceUnavailable)
					fmt.Fprint(w, `{"error":"admission_unavailable"}`)
					return
				}
				if first != string(b) {
					t.Error("changed body")
				}
				fmt.Fprint(w, `{"id":"w","inbox_id":"i"}`)
			}))
			defer s.Close()
			c := New(s.URL, "")
			if path == "/api/works" {
				got, err := c.CreateWork(t.Context(), "orig", CreateWork{})
				if err != nil || got.ID != "w" {
					t.Fatalf("%q %v", got.ID, err)
				}
			} else {
				got, err := c.IngestEvent(t.Context(), Envelope{Source: "monitor", ID: "evt"})
				if err != nil || got.InboxID != "i" {
					t.Fatalf("%q %v", got.InboxID, err)
				}
			}
			if attempts.Load() != 2 {
				t.Fatal(attempts.Load())
			}
		})
	}
}

func TestAdmissionDoesNotRetryInvalidOrUnkeyedRequests(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Idempotency-Key") != "" {
			w.WriteHeader(409)
			return
		}
		w.WriteHeader(502)
	}))
	defer s.Close()
	c := New(s.URL, "")
	if _, err := c.CreateWork(t.Context(), "", CreateWork{}); err == nil {
		t.Fatal("unkeyed")
	}
	if _, err := c.CreateWork(t.Context(), "key", CreateWork{}); err == nil {
		t.Fatal("conflict")
	}
	if _, err := c.IngestEvent(t.Context(), Envelope{}); err == nil {
		t.Fatal("unkeyed event")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.CreateWork(ctx, "key", CreateWork{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if calls.Load() != 3 {
		t.Fatal(calls.Load())
	}
}
