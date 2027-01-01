package loadgen

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func batchConfig(target string) Config {
	c := config(target)
	c.Work, c.Source, c.Type, c.Subject = "", "probe", "probe.observation", "service://lab/pool"
	c.Async, c.BatchSize, c.EventBytes = true, 4, 1024
	c.Rate, c.Duration, c.Timeout = 1000, 4*time.Millisecond, 3*time.Second
	return c
}

func TestPendingReceiptDoesNotStarveLaterReadback(t *testing.T) {
	var second atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			var e struct {
				ID string `json:"event_id"`
			}
			if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
				t.Error(err)
				return
			}
			w.Header().Set("Preference-Applied", "respond-async")
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprintf(w, `{"inbox_id":%q,"state":"NEW"}`, e.ID)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/events/")
		if id == "trial-1" {
			second.Store(true)
		}
		state := "NEW"
		if second.Load() {
			state = "IGNORED"
		}
		fmt.Fprintf(w, `{"inbox_id":%q,"state":%q,"decision":"no_rule","envelope":{"tenant_id":"test","event_id":%q,"source":"probe"}}`, id, state, id)
	}))
	defer srv.Close()
	c := batchConfig(srv.URL)
	c.Concurrency, c.VerifyConcurrency, c.BatchSize = 1, 1, 1
	c.Duration, c.Rate, c.Timeout = 200*time.Millisecond, 10, time.Second
	report, err := Run(t.Context(), c, "token", nil)
	if err != nil || report.Verified != 2 || len(report.Failures) > 0 {
		t.Fatalf("readback blocked behind first pending receipt: %+v %v", report, err)
	}
}

func TestReadbackQueueKeepsBudgetAndOriginalDeadline(t *testing.T) {
	now := time.Now()
	q := receiptQueue{groups: make(chan []Sample, 1), slots: make(chan struct{}, 1)}
	c := &client{Config: batchConfig("http://127.0.0.1")}
	group := []Sample{{Sent: now.Add(-c.Timeout), Admitted: &now}}
	if !q.submit(group) || q.submit(group) {
		t.Fatal("readback queue did not enforce its limit")
	}
	close(q.groups)
	results := make(chan Sample, 1)
	c.verifyReceipts(t.Context(), q, results)
	if len(q.slots) != 0 || len(results) != 1 || (<-results).Failure != "timeout_or_cancelled" {
		t.Fatal("expired receipt did not return its slot and report timeout")
	}
}

func TestSignedBatchMixedStatusesAndReadback(t *testing.T) {
	var lookups atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer token" || r.URL.Path != "/api/events" {
			t.Error("missing auth or invalid path")
		}
		switch r.Method {
		case http.MethodPost:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				return
			}
			mac := hmac.New(sha256.New, []byte("source-key"))
			mac.Write(body)
			if r.Header.Get("X-Harness-Signature") != "sha256="+hex.EncodeToString(mac.Sum(nil)) || r.URL.Query().Get("batch") != "1" || r.Header.Get("Prefer") != "respond-async" {
				t.Error("invalid batch request")
			}
			var items []json.RawMessage
			if json.Unmarshal(body, &items) != nil || len(items) != 4 || !bytes.Equal(items[0], items[1]) || !bytes.Equal(items[2], items[3]) {
				t.Error("bad batch shape or replay")
				return
			}
			for _, item := range items {
				if len(item) != 1024 {
					t.Errorf("event size=%d", len(item))
				}
			}
			w.Header().Set("Preference-Applied", "respond-async")
			w.WriteHeader(http.StatusMultiStatus)
			fmt.Fprint(w, `{"items":[{"event_id":"trial-0","inbox_id":"a","status":202},{"event_id":"trial-0","inbox_id":"a","status":200,"duplicate":true},{"event_id":"trial-2","status":429},{"event_id":"trial-2","inbox_id":"b","status":202}]}`)
		case http.MethodGet:
			n := lookups.Add(1)
			var items []string
			ids := r.URL.Query().Get("ids")
			if n == 1 && ids != "a,a,b" || n == 2 && ids != "b" || n > 2 || r.Header.Get("X-Harness-Signature") != "" {
				t.Errorf("lookup=%d ids=%q", n, ids)
			}
			for _, id := range strings.Split(ids, ",") {
				event, state, tenant := "trial-0", "IGNORED", "test"
				if id == "b" {
					event = "trial-2"
					if n == 1 {
						state = "NEW"
					} else {
						tenant = "wrong"
					}
				}
				items = append(items, fmt.Sprintf(`{"inbox_id":%q,"state":%q,"decision":"no_rule","envelope":{"tenant_id":%q,"event_id":%q,"source":"probe"}}`, id, state, tenant, event))
			}
			fmt.Fprintf(w, `{"items":[%s]}`, strings.Join(items, ","))
		}
	}))
	defer server.Close()
	c := batchConfig(server.URL)
	c.Repeat = 2
	var buf bytes.Buffer
	r, err := RunSigned(t.Context(), c, "token", "source-key", &buf)
	if err != nil || r.Planned != 4 || r.Sent != 4 || r.Requests != 1 || r.Written != 4 || r.Writes != 1 || r.WrittenLag == nil || r.WrittenLag.N != 4 || r.RequestStatuses[207] != 1 || r.Statuses[429] != 1 || r.Accepted != 3 || r.Duplicates != 1 || r.Verified != 2 || r.Failures["wrong_receipt"] != 1 || r.Failures["item_429"] != 1 || lookups.Load() != 2 {
		t.Fatalf("report=%+v err=%v", r, err)
	}
	if strings.Contains(buf.String(), "source-key") || strings.Contains(buf.String(), "token") {
		t.Fatal("sensitive data in samples")
	}
}

func TestBatchArrivalClock(t *testing.T) {
	c := client{Config: batchConfig("http://127.0.0.1:1234"), start: time.Now()}
	c.Rate, c.Duration, c.BatchSize = 11000, time.Minute, 64
	if c.batchWidth() != 56 || c.scheduled(1).Sub(c.start) != time.Second/11000 {
		t.Fatal("unexpected individual arrival clock")
	}
	c.BatchRate = 200
	if err := c.validate(); err != nil || c.batchWidth() != 55 {
		t.Fatal(err, c.batchWidth())
	}
	for i := int64(0); i < 660000; i++ {
		if got, want := c.scheduled(i).Sub(c.start), time.Duration(i/55)*5*time.Millisecond; got != want {
			t.Fatalf("event %d: %s, want %s", i, got, want)
		}
	}
	for _, rate := range []int64{-1, 125, 199, 203, 11000, 22000} {
		c.BatchRate = rate
		if c.validate() == nil {
			t.Errorf("accepted batch rate %d", rate)
		}
	}
	c.BatchRate, c.BatchSize = 200, 54
	if c.validate() == nil {
		t.Fatal("accepted oversized group")
	}
	c.BatchSize, c.Duration = 64, time.Minute+time.Millisecond
	if c.validate() == nil {
		t.Fatal("accepted partial group")
	}
}

func TestRecoveryKeepsBurstDeadline(t *testing.T) {
	c := client{Config: batchConfig("http://127.0.0.1:1234"), start: time.Now()}
	c.Rate, c.Duration, c.BatchSize, c.BatchRate = 11000, time.Minute, 64, 250
	c.RecoveryRate, c.RecoverySeconds = 2750, 60
	if err := c.validate(); err != nil {
		t.Fatal(err)
	}
	if c.planned() != 825000 || c.windowEnd(659999) != time.Minute || c.windowEnd(660000) != 2*time.Minute {
		t.Fatal("recovery changed the burst boundary")
	}
	for index, offset := range map[int64]int64{659999: 59996, 660000: 60000, 660010: 60000, 660011: 60004, 824999: 119996} {
		if c.scheduled(index).Sub(c.start) != time.Duration(offset)*time.Millisecond {
			t.Fatalf("incorrect phase clock at %d", index)
		}
	}
	for _, invalid := range []func(*Config){
		func(c *Config) { c.BatchRate = 0 },
		func(c *Config) { c.RecoveryRate = 0 },
		func(c *Config) { c.RecoveryRate = 2751 },
		func(c *Config) { c.RecoveryRate = c.Rate },
		func(c *Config) { c.RecoverySeconds = 0 },
		func(c *Config) { c.RecoverySeconds = 1 << 60 },
	} {
		bad := c.Config
		invalid(&bad)
		if bad.validate() == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}

func TestBatchBoundsAndMalformedResponses(t *testing.T) {
	invalid := []func(*Config){
		func(c *Config) { c.BatchSize = 65 },
		func(c *Config) { c.Async = false },
		func(c *Config) { c.EventBytes = 1 << 20 },
		func(c *Config) { c.EventBytes = 1 },
		func(c *Config) { c.VerifyConcurrency = 4097 },
	}
	for i, set := range invalid {
		c := batchConfig("http://127.0.0.1:0")
		set(&c)
		if _, err := Run(t.Context(), c, "token", nil); err == nil {
			t.Errorf("accepted invalid config #%d", i)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Preference-Applied", "respond-async")
		w.WriteHeader(202)
		fmt.Fprint(w, `{"items":[{"event_id":"trial-0","inbox_id":"a","status":202}]}`)
	}))
	defer server.Close()
	r, err := Run(t.Context(), batchConfig(server.URL), "token", nil)
	if err != nil || r.Accepted != 0 || r.Failures["invalid_receipt"] != 4 || r.Verified != 0 {
		t.Fatal(r, err)
	}
}

func TestCancelWhileCheckingBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.Header().Set("Preference-Applied", "respond-async")
			w.WriteHeader(202)
			fmt.Fprint(w, `{"items":[{"event_id":"trial-0","status":202,"inbox_id":"a"},{"event_id":"trial-1","status":202,"inbox_id":"b"}]}`)
			return
		}
		cancel()
		<-r.Context().Done()
	}))
	defer server.Close()
	c := batchConfig(server.URL)
	c.Duration = 2 * time.Millisecond
	r, err := Run(ctx, c, "token", nil)
	if !errors.Is(err, context.Canceled) || r.Sent != 2 || r.Accepted != 2 || r.Verified != 0 || r.Failures["timeout_or_cancelled"] != 2 {
		t.Fatal(r, err)
	}
}

func TestEventQueueAndMonotonicOffsets(t *testing.T) {
	c := batchConfig("http://127.0.0.1")
	c.Duration = 2 * time.Second
	c.QueueDelay = 500 * time.Millisecond
	if c.senderCapacity(2000, 4) != 125 || c.senderCapacity(8, 4) != 2 {
		t.Fatal("queue is not bounded by the requested arrival window")
	}
	for _, delay := range []time.Duration{-1, c.Timeout + 1} {
		c.QueueDelay = delay
		if c.validate() == nil {
			t.Fatal(delay)
		}
	}
	c.Rate, c.Timeout, c.QueueDelay = 100000, time.Minute, time.Second
	if c.validate() == nil {
		t.Fatal("too many queued events")
	}
	c = batchConfig("http://127.0.0.1")
	if c.senderCapacity(1000, 4) != c.Concurrency {
		t.Fatal("default queue changed")
	}
	base := time.Now()
	at := func(n int) *time.Time { v := base.Add(time.Duration(n)); return &v }
	s := Sample{Sent: *at(13), Written: at(19), Admitted: at(27), Finished: *at(42)}
	s.recordOffsets(base)
	if s.SentNS != 13 || s.WrittenNS != 19 || s.AdmittedNS != 27 || s.FinishedNS != 42 {
		t.Fatalf("offsets=%+v", s)
	}
}
