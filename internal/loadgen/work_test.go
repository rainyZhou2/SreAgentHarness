package loadgen

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestSubjectAndRedeliverySchedule(t *testing.T) {
	c := batchConfig("http://127.0.0.1")
	c.SubjectSpan, c.RedeliverEvery = 2, 3
	cl := client{Config: c, start: time.Now()}
	var previous []byte
	for i, first := range []int64{0, 1, 2, 2, 4, 5, 6, 6, 8} {
		e := c.event(int64(i))
		want := []string{"0", "0", "1", "1", "1", "2", "2", "2", "3"}[i]
		if e.first != first || e.subject != c.Subject+"/"+want {
			t.Fatalf("index %d event %+v", i, e)
		}
		body, err := c.encodeEvent(e, cl.scheduled(e.first).UTC())
		if err != nil || len(body) != 1024 || bytes.Equal(previous, body) != (int64(i) != first) {
			t.Fatalf("invalid delivery %d: %v", i, err)
		}
		previous = body
	}
	c.Repeat, c.RedeliverEvery = 2, 0
	if c.event(4) != c.event(5) || c.event(5).id != "trial-4" || !strings.HasSuffix(c.event(5).subject, "/1") {
		t.Fatal("repeat does not preserve the first delivery")
	}
}

func TestWorkloadBoundsAndRequiredWork(t *testing.T) {
	for _, change := range []func(*Config){
		func(c *Config) { c.RedeliverEvery = -1 },
		func(c *Config) { c.Repeat, c.RedeliverEvery = 2, 2 },
		func(c *Config) { c.SubjectSpan = -1 },
		func(c *Config) { c.SubjectSpan, c.Subject = 1, strings.Repeat("x", 512) },
		func(c *Config) { *c = config(c.Target); c.ExpectWork = true },
	} {
		c := batchConfig("http://127.0.0.1")
		change(&c)
		if _, err := Run(t.Context(), c, "token", nil); err == nil {
			t.Fatal("invalid workload accepted")
		}
	}
	cl := client{Config: batchConfig("http://127.0.0.1")}
	s := Sample{Event: "trial-0", Inbox: "i"}
	r := receipt{ID: "i", State: "IGNORED", Decision: "no_rule"}
	r.Envelope.Event, r.Envelope.Source, r.Envelope.Tenant = s.Event, cl.Source, cl.Tenant
	if cl.checkReceipt(&s, r) != "" {
		t.Fatal("unexpected change to uncorrelated workloads")
	}
	cl.ExpectWork = true
	if cl.checkReceipt(&s, r) != "expected_work" || s.Decision != "no_rule" {
		t.Fatal("accepted an ignored event as a Work")
	}
	r.State, r.Decision, r.Work = "PROCESSED", "attached_throttled", "w"
	if cl.checkReceipt(&s, r) != "" || s.Decision != r.Decision || s.Work != r.Work {
		t.Fatal("lost Work or decision")
	}
}
