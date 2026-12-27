package workclient

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"go-sre-harness/internal/eventing"
)

func TestIngestEventWritesOnlyCurrentWireContract(t *testing.T) {
	c := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		e, err := eventing.DecodeWire(b)
		if err != nil || e.Source != "monitor" || e.ID != "a" || e.TenantID != "" || e.DedupKey != "fingerprint" || e.CorrelationKey != "context" || string(e.Payload) != `{"n":2}` {
			t.Errorf("wire: %+v %v", e, err)
		}
		w.WriteHeader(202)
		_, _ = w.Write([]byte(`{"inbox_id":"entry"}`))
	}))
	defer c.Close()
	client := New(c.URL, "")
	_, err := client.IngestEvent(t.Context(), Envelope{ID: "a", SchemaVersion: 1, TenantID: "local", Source: "monitor", DedupKey: "fingerprint", CorrelationKey: "context", Payload: json.RawMessage(`{"n":2}`)})
	if err != nil {
		t.Fatal(err)
	}
}
