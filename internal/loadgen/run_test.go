package loadgen

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func config(target string) Config {
	return Config{Target: target, Rate: 100, Duration: 10 * time.Millisecond, Concurrency: 2, Timeout: time.Second, Run: "trial", Tenant: "test", Work: "w"}
}

func TestEventAcceptedAndVerified(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer SECRET" {
			t.Error("missing authorization")
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /api/events":
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil || body["tenant_id"] != nil || body["source_id"] != "bench" || body["event_id"] != "trial-0" || body["schema_version"] != float64(2) {
				t.Errorf("body=%v", body)
			}
			w.WriteHeader(202)
			fmt.Fprint(w, `{"state":"NEW","inbox_id":"i"}`)
		case "GET /api/events/i":
			fmt.Fprint(w, `{"inbox_id":"i","state":"PROCESSED","work_id":"w","decision":"created","envelope":{"tenant_id":"test","event_id":"trial-0","source":"bench"}}`)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer srv.Close()
	c := config(srv.URL)
	c.Work = ""
	c.Source = "bench"
	c.Subject = "service://lab/search"
	c.Type = "alert.firing"
	var raw bytes.Buffer
	report, err := Run(t.Context(), c, "SECRET", &raw)
	if err != nil || report.Accepted != 1 || report.Verified != 1 || report.Sent != 1 || report.Planned != 1 || strings.Contains(raw.String(), "SECRET") || !strings.Contains(raw.String(), "trial-0") {
		t.Fatal(report, err, raw.String())
	}
}

func TestReconnectComparesDurableBody(t *testing.T) {
	for _, bad := range []bool{false, true} {
		event := func(n int) string {
			return fmt.Sprintf(`{"schema_version":1,"event_id":"e%d","tenant_id":"test","work_id":"w","sequence":%d,"type":"work.created","payload":{"n":%d}}`, n, n, n)
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/works/w":
				fmt.Fprint(w, `{"id":"w","tenant_id":"test","last_event_seq":2}`)
			case "/api/works/w/events/stream":
				w.Header().Set("Content-Type", "text/event-stream")
				n := 1
				if r.Header.Get("Last-Event-ID") == "1" {
					n = 2
				}
				body := event(n)
				if bad && n == 2 {
					body = strings.Replace(body, `"n":2`, `"n":3`, 1)
				}
				fmt.Fprintf(w, "id: %d\ndata: %s\n\n", n, body)
			case "/api/works/w/events":
				fmt.Fprintf(w, `{"schema_version":1,"next_after_seq":2,"items":[%s,%s]}`, event(1), event(2))
			default:
				t.Error(r.URL.Path)
			}
		}))
		c := config(srv.URL)
		c.ReconnectEvery = 1
		report, err := Run(t.Context(), c, "bearer", nil)
		srv.Close()
		if err != nil || (report.Verified == 1) == bad || (report.Failures["event_mismatch"] == 1) != bad {
			t.Fatal(report, err)
		}
	}
}

func TestRejectUnsafeOrUnboundedLoad(t *testing.T) {
	for _, target := range []string{"http://example.com", "https://user:pass@example.com", "http://127.0.0.1:123/?token=secret", "javascript:alert(1)"} {
		if _, err := Run(t.Context(), config(target), "secret", nil); err == nil {
			t.Fatal(target)
		}
	}
	c := config("https://example.com")
	c.Duration = time.Hour * 24
	c.Rate = 20000
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r, err := Run(ctx, c, "secret", nil)
	if err == nil || r.Planned != 1728000000 || r.Sent != 0 || r.Missed != r.Planned {
		t.Fatal(r, err)
	}
}

func TestAsyncReceiptNeedsServerConfirmation(t *testing.T) {
	for _, applied := range []bool{false, true} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				if r.Header.Get("Prefer") != "respond-async" {
					t.Error("missing preference")
				}
				if applied {
					w.Header().Set("Preference-Applied", "respond-async")
				}
				w.WriteHeader(http.StatusAccepted)
				fmt.Fprint(w, `{"state":"NEW","inbox_id":"i"}`)
				return
			}
			if r.Header.Get("Prefer") != "" {
				t.Error("preference on read")
			}
			fmt.Fprint(w, `{"inbox_id":"i","state":"IGNORED","decision":"ignored","envelope":{"tenant_id":"test","event_id":"trial-0","source":"probe"}}`)
		}))
		c := config(srv.URL)
		c.Async = true
		if c.validate() == nil {
			t.Fatal("stream should reject async mode")
		}
		c.Work, c.Source, c.Type, c.Subject = "", "probe", "probe.observation", "service://lab/pool"
		report, err := Run(t.Context(), c, "SECRET", nil)
		srv.Close()
		if err != nil || applied && (report.Verified != 1 || len(report.Failures) > 0) || !applied && (report.Verified != 0 || report.Failures["async_not_applied"] != 1) {
			t.Fatalf("applied=%v report=%+v err=%v", applied, report, err)
		}
	}
}

func TestAsyncReadbackDoesNotBlockAdmission(t *testing.T) {
	second := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			var body struct {
				ID string `json:"event_id"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
				return
			}
			if body.ID == "trial-1" {
				close(second)
			}
			w.Header().Set("Preference-Applied", "respond-async")
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprintf(w, `{"inbox_id":%q,"state":"NEW"}`, body.ID)
			return
		}
		select {
		case <-second:
		case <-r.Context().Done():
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/events/")
		fmt.Fprintf(w, `{"inbox_id":%q,"state":"IGNORED","decision":"no_rule","envelope":{"tenant_id":"test","event_id":%q,"source":"probe"}}`, id, id)
	}))
	defer srv.Close()
	c := config(srv.URL)
	c.Work, c.Source, c.Type, c.Subject = "", "probe", "probe.observation", "service://lab/pool"
	c.Async, c.Concurrency, c.Duration = true, 1, 20*time.Millisecond
	r, err := Run(t.Context(), c, "token", nil)
	if err != nil || r.Planned != 2 || r.Sent != 2 || r.Verified != 2 {
		t.Fatalf("confirmation blocked admission: %+v err=%v", r, err)
	}
}
