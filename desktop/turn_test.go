package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"go-sre-harness/desktop/harness"
)

func TestSendTurnApprovalMode(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Mode    string `json:"tool_approval_mode"`
			Context struct{ Services []string }
		}
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil || input.Mode != "ask" || len(input.Context.Services) != 1 || r.URL.Path != "/api/sessions/test/turns" {
			t.Errorf("bad turn: %+v (%v)", input, err)
		}
		_, _ = w.Write([]byte(`{"turn":{"id":"1"}}`))
	}))
	defer server.Close()
	client, err := harness.New(server.URL, harness.Credentials{Mode: "bearer", Token: "test-token"})
	if err != nil {
		t.Fatal(err)
	}
	app := &App{ctx: context.Background(), client: client}
	if _, err = app.SendTurn("test", "diagnose", TurnContext{ToolApprovalMode: "ask", Services: []string{"checkout"}}); err != nil {
		t.Fatal(err)
	}
	if _, err = app.SendTurn("test", "diagnose", TurnContext{ToolApprovalMode: "unknown"}); err == nil {
		t.Fatal("unknown mode was submitted")
	}
}
