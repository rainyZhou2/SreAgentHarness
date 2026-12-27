package lifecyclehttp

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workengine"
)

func testEndpoint(t *testing.T, h http.HandlerFunc) Endpoint {
	t.Helper()
	srv := httptest.NewTLSServer(h)
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	e := Endpoint{URL: srv.URL, CAFile: filepath.Join(dir, "ca"), TokenFile: filepath.Join(dir, "token")}
	for file, data := range map[string][]byte{e.CAFile: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), e.TokenFile: []byte("first")} {
		if err := os.WriteFile(file, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return e
}

func TestBoundMeasurements(t *testing.T) {
	endpoint := testEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/breach" || r.Header.Get("Idempotency-Key") != "key" || r.Header.Get("Authorization") != "Bearer rotated" {
			t.Error("unbound measurement")
		}
		var req orchestration.LifecycleRequest
		if json.NewDecoder(r.Body).Decode(&req) != nil || req.Fence != 19 {
			t.Error("missing fence")
		}
		fmt.Fprint(w, `{"idempotency_key":"key","result":{"ratio":0.52}}`)
	})
	c, err := New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := os.WriteFile(endpoint.TokenFile, []byte("rotated"), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := c.Observe(t.Context(), orchestration.LifecycleRequest{IdempotencyKey: "key", Fence: 19})
	if err != nil || out.Ratio != .52 {
		t.Fatal(out, err)
	}
}

func TestReplayTransportFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		code int
		data string
		want error
	}{
		{202, "", orchestration.ErrLifecyclePending}, {503, "", orchestration.ErrLifecycleTransient},
		{403, "secret", nil}, {307, "", nil}, {200, `{"idempotency_key":"other","result":{}}`, nil}, {200, `{"idempotency_key":"key","result":null}`, nil},
		{200, `{"idempotency_key":"other","idempotency_key":"key","result":{}}`, nil}, {200, strings.Repeat("x", 1<<20+1), nil},
	} {
		t.Run(fmt.Sprint(tc.code), func(t *testing.T) {
			e := testEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/replay" {
					t.Error("followed redirect")
				}
				w.Header().Set("Location", "/elsewhere")
				w.WriteHeader(tc.code)
				fmt.Fprint(w, tc.data)
			})
			c, err := New(e)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			req := orchestration.LifecycleRequest{IdempotencyKey: "key", Fence: 2}
			_, err = c.Replay(t.Context(), req)
			if err == nil || strings.Contains(err.Error(), "secret") || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("unsafe response: %v", err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if _, err = c.Replay(ctx, req); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}

func TestRejectUnsafeEndpoint(t *testing.T) {
	for _, u := range []string{"http://observer", "https://a@observer", "https://host?a=1", "https://host/#x", "https://host/path", "https://"} {
		if (Endpoint{URL: u, TokenFile: "token"}).Validate() == nil {
			t.Errorf("accepted %s", u)
		}
	}
}

func TestMeasureAndReviewUsePinnedInputs(t *testing.T) {
	diff := action.FieldDiff{Field: "limit", Before: "old", After: "new"}
	a := action.Record{Plan: action.Plan{ID: "a", WorkID: "w", TenantID: "t", TargetUID: "uid", TargetVersion: "rv", TargetRef: "service://test/cart", IntentHash: "hash"}}
	a.Preflight = &action.PreflightResult{Preview: &action.ChangePreview{Diffs: []action.FieldDiff{diff}}}
	var w work.Work
	w.ID, w.TenantID = "w", "t"
	trial := orchestration.TrialRequest{Intervention: evidence.Intervention{Target: a.TargetRef, Field: diff.Field, Before: diff.Before, After: diff.After}, ControlFirst: true}
	e := testEndpoint(t, func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		if key == "" || r.Header.Get("Authorization") != "Bearer first" {
			t.Error("missing request identity")
		}
		switch r.URL.Path {
		case "/v1/measure":
			var req struct {
				orchestration.LifecycleRequest
				Trial orchestration.TrialRequest `json:"trial"`
			}
			if json.NewDecoder(r.Body).Decode(&req) != nil || req.Trial != trial || req.Fence != 21 || key != "measure" || req.Version != a.TargetVersion {
				t.Error("unbound trial")
			}
			fmt.Fprint(w, `{"idempotency_key":"measure","result":{"Context":"measured","Trial":{"ControlFirst":true}}}`)
		case "/v1/review":
			var req reviewRequest
			if json.NewDecoder(r.Body).Decode(&req) != nil || req.ActionID != a.ID || req.Tenant != a.TenantID || req.Diff != diff || req.IntentHash != a.IntentHash || req.TargetUID != a.TargetUID || req.Version != a.TargetVersion {
				t.Error("wrong review scope")
			}
			fmt.Fprintf(w, `{"idempotency_key":%q,"result":{"data":{"requests":20}}}`, key)
		default:
			t.Error("unexpected route")
		}
	})
	c, err := New(e)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	m, err := c.Measure(t.Context(), orchestration.LifecycleRequest{IdempotencyKey: "measure", Fence: 21, Version: a.TargetVersion}, trial)
	if err != nil || !m.Trial.ControlFirst || m.Context != "measured" {
		t.Fatal(m, err)
	}
	o, err := c.Review(t.Context(), w, a)
	if err != nil || string(o.Data) != `{"requests":20}` {
		t.Fatal(o, err)
	}
	w.TenantID = "foreign"
	if _, err := c.Review(t.Context(), w, a); !errors.Is(err, workengine.ErrReviewScope) {
		t.Fatal(err)
	}
}
