package workapi_test

import (
	"go-sre-harness/internal/auth"
	"net/http"
	"strings"
	"testing"
)

func TestFailbackRequiresDedicatedTrustedIngestion(t *testing.T) {
	e := newTest(t)
	if e.api.RouteRoles()["POST /api/works/{id}/failback"] != auth.Admin {
		t.Fatal("unprotected probe")
	}
	for _, tc := range []struct {
		role, path, body string
		status           int
	}{
		{"operator", "/api/works/w/failback", "{}", 403},
		{"admin", "/api/works/w/failback", `{"passed":true}`, 400},
		{"admin", "/api/world/facts", `{"subject_ref":"service://prod/cart","source":"failback-probe","predicate":"receipt.failback.forged","value":"passed"}`, 403},
		{"operator", "/api/world/facts", `{"subject_ref":"service://prod/cart","source":"other","predicate":"receipt.failback.forged","value":"passed"}`, 403},
	} {
		req, err := http.NewRequest(http.MethodPost, e.srv.URL+tc.path, strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Roles", tc.role)
		req.Header.Set("X-User", "observer")
		req.Header.Set("X-Tenant", "t")
		res, err := e.srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.status {
			t.Errorf("%s as %s = %d, want %d", tc.path, tc.role, res.StatusCode, tc.status)
		}
	}
}
