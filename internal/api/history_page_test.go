package api_test

import (
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"go-sre-harness/internal/api"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/memory"
)

func TestLocalHistoryPageRoutes(t *testing.T) {
	st, err := localstore.Open(filepath.Join(t.TempDir(), "h.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	s := &api.Server{Store: st}
	s.Extend(&api.MemoryAPI{Server: s, Store: st})
	handler := s.Handler()
	for _, user := range []string{"alice", "bob", "alice"} {
		if _, _, err := st.CreateRun(t.Context(), domain.CreateRunRequest{TenantID: "t", GoalRef: "goal", InitiatorID: user}); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"x", "y"} {
		if _, _, err := st.CreateSession(t.Context(), domain.CreateSessionRequest{TenantID: "t", ActorID: "alice", IdempotencyKey: id}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := st.CreateMemory(t.Context(), memory.NewMemory{TenantID: "t", Scope: "organization", ContentHash: id, Subject: id, Title: "稳定 " + id, Status: memory.Approved, Sensitivity: "public"}); err != nil {
			t.Fatal(err)
		}
	}
	type result struct {
		Runs     []domain.Run
		Sessions []domain.Session
		Memories []memory.Memory
		Next     string `json:"next_cursor"`
	}
	get := func(url string, want int) result {
		req := httptest.NewRequest("GET", url, nil)
		req.Header.Set("X-Tenant-ID", "t")
		req.Header.Set("X-Actor-ID", "alice")
		req.Header.Set("X-Roles", "operator")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		var got result
		if rec.Code != want || json.Unmarshal(rec.Body.Bytes(), &got) != nil {
			t.Fatalf("%s: %d %s", url, rec.Code, rec.Body.String())
		}
		return got
	}
	for _, path := range []string{"/api/runs?limit=1", "/api/sessions?limit=1", "/api/memories?q=稳定&limit=1"} {
		first := get(path, 200)
		if first.Next == "" {
			t.Fatalf("missing cursor %s %+v", path, first)
		}
		second := get(path+"&cursor="+first.Next, 200)
		if second.Next != "" || len(second.Runs)+len(second.Sessions)+len(second.Memories) != 1 {
			t.Fatal(path, second)
		}
		if len(second.Runs) > 0 && (*second.Runs[0].InitiatorID != "alice" || second.Runs[0].ID == first.Runs[0].ID) {
			t.Fatal("bad ownership or duplicate")
		}
		get(path+"&cursor=bad", 400)
	}
}
