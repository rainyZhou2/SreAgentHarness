package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"

	"go-sre-harness/internal/artifact"
	gw "go-sre-harness/internal/gateway"
)

type segmentSink chan Segment

func (s segmentSink) InsertStreamSegment(ctx context.Context, seg Segment) error {
	select {
	case s <- seg:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestSegmentOwnershipAndIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := make(segmentSink, 2)
		mem := artifact.NewMemory()
		r := Recorder{Store: store, Artifacts: mem}
		for _, tenant := range []string{"first", "second"} {
			r.PublishDelta(tenant, "run", "step", "req", gw.Event{Type: gw.EvTextDelta, Text: tenant})
		}
		for _, tenant := range []string{"first", "second"} {
			r.PublishDelta(tenant, "run", "step", "req", gw.Event{Type: gw.EvCompleted})
		}
		synctest.Wait()
		if len(store) != 2 {
			t.Fatalf("segments=%d", len(store))
		}
		seen := map[string]bool{}
		for range 2 {
			seg := <-store
			raw, err := mem.Get(t.Context(), seg.TenantID, seg.Ref)
			if err != nil {
				t.Fatal(err)
			}
			var ds []Delta
			if err := json.Unmarshal(raw, &ds); err != nil {
				t.Fatal(err)
			}
			if seen[seg.TenantID] || len(ds) != 2 || seg.FirstSeq != 1 || seg.LastSeq != 2 || ds[0].Event.Text != seg.TenantID || ds[1].TenantID != seg.TenantID {
				t.Fatalf("misattributed segment %+v %+v", seg, ds)
			}
			seen[seg.TenantID] = true
		}
	})
}

func TestBoundedFlushAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := make(segmentSink)
		var logs bytes.Buffer
		r := Recorder{Store: store, Artifacts: artifact.NewMemory(), MaxFlushes: 1, Log: slog.New(slog.NewTextHandler(&logs, nil))}
		send := func(step string) { r.PublishDelta("tenant", "run", step, step, gw.Event{Type: gw.EvCompleted}) }
		send("first")
		synctest.Wait()
		send("second")
		synctest.Wait()
		if !strings.Contains(logs.String(), "saturated") {
			t.Fatalf("no overload warning: %s", logs.String())
		}
		if seg := <-store; seg.ModelRequestID != "first" {
			t.Fatalf("segment %+v", seg)
		}
		synctest.Wait()
		send("third")
		if seg := <-store; seg.ModelRequestID != "third" {
			t.Fatalf("segment %+v", seg)
		}
		synctest.Wait()
		if len(r.open) != 0 || len(r.flushSem) != 0 {
			t.Fatal("retained closed request")
		}
	})
}
