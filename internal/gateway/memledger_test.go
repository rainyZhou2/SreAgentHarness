package gateway

import (
	"strconv"
	"sync"
	"testing"
	"time"
)

func recordModelCall(t *testing.T, ledger *MemLedger, id string) {
	t.Helper()
	ctx, scope := t.Context(), Scope{TenantID: "tenant"}
	for _, err := range []error{
		ledger.CreateModelRequest(ctx, scope, RequestRecord{ID: id}),
		ledger.StartModelAttempt(ctx, scope, AttemptRecord{ID: id, ModelRequestID: id}),
		ledger.AppendUsage(ctx, scope.TenantID, UsageRecord{AttemptID: id, Revision: 1, CostMicros: 3}),
		ledger.AppendUsage(ctx, scope.TenantID, UsageRecord{AttemptID: id, Revision: 2, CostMicros: 1}),
		ledger.FinishModelAttempt(ctx, scope, AttemptResult{ID: id, ModelRequestID: id}),
		ledger.FinishModelRequest(ctx, scope, RequestResult{ID: id, Status: "SUCCEEDED"}),
	} {
		if err != nil {
			t.Error(err)
			return
		}
	}
}

func TestRecentLedgerRetention(t *testing.T) {
	recent, full := NewRecentLedger(), NewMemLedger()
	const total = recentLedgerLimit + 1
	for i := range total {
		id := strconv.Itoa(i)
		recordModelCall(t, recent, id)
		recordModelCall(t, full, id)
	}
	if len(recent.Requests) != recentLedgerLimit || len(recent.Attempts) != recentLedgerLimit ||
		len(recent.Results) != recentLedgerLimit || len(recent.Usage) != recentLedgerLimit {
		t.Fatal("recent history exceeded its retention window")
	}
	if err := recent.FinishModelRequest(t.Context(), Scope{}, RequestResult{ID: "0"}); err != nil {
		t.Fatal(err)
	}
	last := strconv.Itoa(total - 1)
	if recent.Requests["0"] != nil || recent.Requests[last] == nil || recent.Requests[last].Result == nil ||
		recent.Attempts[0].ID != "1" || recent.Results[0].ID != "1" || recent.Usage[recentLedgerLimit-1].AttemptID != last {
		t.Fatal("stale or missing records after eviction")
	}
	if len(full.Requests) != total || len(full.Attempts) != total || len(full.Results) != total || len(full.Usage) != 2*total {
		t.Fatal("default ledger discarded records")
	}
	spent, err := full.SpentMicros(t.Context(), "tenant", time.Time{})
	if err != nil || spent != total {
		t.Fatalf("full ledger spend = %d, err = %v", spent, err)
	}
	if _, err := recent.SpentMicros(t.Context(), "tenant", time.Time{}); err == nil {
		t.Fatal("partial usage must not authorize budgeted calls")
	}
}

func TestRecentLedgerConcurrentWriters(t *testing.T) {
	m := NewRecentLedger()
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Go(func() {
			for i := range recentLedgerLimit {
				recordModelCall(t, m, strconv.Itoa(worker*recentLedgerLimit+i))
			}
		})
	}
	wg.Wait()
	if len(m.Requests) != recentLedgerLimit || len(m.Attempts) != recentLedgerLimit ||
		len(m.Results) != recentLedgerLimit || len(m.Usage) != recentLedgerLimit {
		t.Fatal("concurrent writes violated retention bounds")
	}
}

func TestRecentLedgerCopiesUsageOutOfResponse(t *testing.T) {
	m := NewRecentLedger()
	resp := Response{Usage: Usage{InputTokens: 42}}
	if err := m.AppendUsage(t.Context(), "tenant", UsageRecord{Usage: &resp.Usage}); err != nil {
		t.Fatal(err)
	}
	resp.Usage.InputTokens++
	if m.Usage[0].Usage.InputTokens != 42 {
		t.Fatal("ledger kept a pointer into the model response")
	}
}
