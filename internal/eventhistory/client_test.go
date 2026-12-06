package eventhistory

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go-sre-harness/internal/eventing"
)

func TestHistoryClientBindsAuthenticatedPagesToSource(t *testing.T) {
	t.Setenv("EVENT_HISTORY_TEST_TOKEN", "test-token")
	now := time.Now().UTC()
	const tenant = "t1"
	var requests atomic.Int32
	endpoint := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		replyTenant, wantCursor := tenant, ""
		if requests.Add(1) > 1 {
			replyTenant, wantCursor = "other-tenant", "upstream:42"
		}
		if r.Method != http.MethodGet || r.URL.Path != "/events" || r.Header.Get("Authorization") != "Bearer test-token" ||
			q.Get("tenant_id") != tenant || q.Get("source") != "alerts" || q.Get("cursor") != wantCursor || q.Get("limit") != "100" {
			t.Errorf("unexpected history request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"tenant_id": replyTenant, "source": "alerts", "next_cursor": "upstream:42",
			"high_watermark": true, "closed_window": map[string]time.Time{"from": now.Add(-time.Minute), "through": now}}); err != nil {
			t.Error(err)
		}
	}))
	defer endpoint.Close()
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: endpoint.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	client, err := New("alerts", eventing.HistoryConfig{URL: endpoint.URL + "/events", TokenEnv: "EVENT_HISTORY_TEST_TOKEN", CAFile: caFile})
	if err != nil {
		t.Fatal(err)
	}
	req := eventing.SourceReconcileRequest{TenantID: tenant, Source: "alerts", Cursor: "other-provider:99", Limit: 100}
	first, err := client.Reconcile(context.Background(), req)
	if err != nil || first.ClosedWindow == nil || !first.ClosedWindow.Through.Equal(now) || first.NextCursor == "upstream:42" {
		t.Fatalf("first page: %+v %v", first, err)
	}
	req.Cursor = first.NextCursor
	if _, err := client.Reconcile(context.Background(), req); err == nil {
		t.Fatal("unrelated history partition was accepted")
	}
}
