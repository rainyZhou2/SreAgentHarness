package notify

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestIncidentRelay(t *testing.T) {
	for _, bad := range []string{"http://example.org", "https://user:pass@example.org", "https://localhost", "https://169.254.169.254/", "https://foo.example/path?key=x", "https://example.org/#bad"} {
		if ValidateRelay(bad) == nil {
			t.Error(bad)
		}
	}
	if err := ValidateRelay("https://relay.example/messages"); err != nil {
		t.Fatal(err)
	}
	for code, want := range map[int]string{204: "delivered", 400: "failed", 302: "failed", 503: "retry", 429: "retry"} {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, err := io.ReadAll(r.Body)
			if err != nil || string(b) != `{"message":"hello"}` || r.Header.Get("Idempotency-Key") != "nonce" || r.Method != "POST" {
				t.Errorf("payload %q", b)
			}
			w.WriteHeader(code)
		}))
		relay := IncidentRelay{client: srv.Client()}
		if got := relay.Send(context.Background(), srv.URL, "nonce", "hello"); got != want {
			t.Error(code, got)
		}
		srv.Close()
	}
}
