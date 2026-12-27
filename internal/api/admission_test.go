package api_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/admission"
	"go-sre-harness/internal/api"
	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/workapi"
)

type blockedRoles struct{ calls int }

func (r *blockedRoles) RolesFor(context.Context, string, string) ([]auth.Role, error) {
	r.calls++
	if r.calls == 1 {
		return nil, io.ErrUnexpectedEOF
	}
	return nil, errors.New("private session details")
}

type deadlineWriter struct {
	*httptest.ResponseRecorder
	read, write time.Time
}

func (w *deadlineWriter) SetReadDeadline(d time.Time) error  { w.read = d; return nil }
func (w *deadlineWriter) SetWriteDeadline(d time.Time) error { w.write = d; return nil }

func TestAdmissionOnlyAppliesToDurableIntake(t *testing.T) {
	const token = "test-operator"
	tok, err := auth.NewStaticTokens([]auth.StaticToken{{SHA256: auth.HashToken(token), Tenant: "t", Subject: "u", Roles: []auth.Role{auth.Operator}}})
	if err != nil {
		t.Fatal(err)
	}
	roles := &blockedRoles{}
	srv := &api.Server{Auth: &auth.Chain{Authenticators: []auth.Authenticator{tok}, Roles: roles}, Admission: admission.New(time.Minute, 2, func(err error) bool { return errors.Is(err, io.ErrUnexpectedEOF) }, nil)}
	srv.Extend(&workapi.API{})
	h := srv.Handler()
	for path, expected := range map[string]int{"/api/works": 2, "/api/events": 2, "/api/sources/am/events": 2, "/api/runs": 1, "/api/actions/a/approve": 1, "/api/works/w/commands": 1} {
		t.Run(path, func(t *testing.T) {
			roles.calls = 0
			req := httptest.NewRequest(http.MethodPost, path, nil)
			req.Header.Set("Authorization", "Bearer "+token)
			w := &deadlineWriter{ResponseRecorder: httptest.NewRecorder()}
			h.ServeHTTP(w, req)
			if w.Code != http.StatusServiceUnavailable || roles.calls != expected || strings.Contains(w.Body.String(), "private") || w.Header().Get("WWW-Authenticate") != "" {
				t.Fatalf("calls=%d status=%d body=%s", roles.calls, w.Code, w.Body.String())
			}
			if expected == 2 && (w.read.IsZero() || !w.write.After(w.read) || time.Until(w.write) > 70*time.Second) {
				t.Fatalf("intake deadlines read=%v write=%v", w.read, w.write)
			}
			if expected == 1 && (!w.read.IsZero() || !w.write.IsZero()) {
				t.Fatal("non-intake route received intake deadlines")
			}
		})
	}
}
