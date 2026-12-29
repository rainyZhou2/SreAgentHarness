package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
)

const privateRecording = `{"schema_version":2,"goal":"private-goal","calls":[
{"step_seq":2,"tool":"private-tool","version":"private-v1","target":"private-target","args":{"key":"private-input"},"output":{"value":"private-output"},"outcome":"ok","note":"private-note"},
{"step_seq":3,"tool":"private-future","version":"private-v1","args":{},"outcome":"failed"}]}`

func forkArgs(t *testing.T, raw string) []string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source.json")
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	return []string{"fork", path, "-digest", cpkit.HashBytes([]byte(raw)), "-step", "2"}
}

func runFork(t *testing.T, ctx context.Context, args []string) (int, string, string) {
	t.Helper()
	var out, stderr bytes.Buffer
	code := WorkBench(ctx, args, func(k string) string {
		t.Errorf("access to environment %s", k)
		return "private-credential"
	}, &out, &stderr)
	return code, out.String(), stderr.String()
}

func forkEvent(w http.ResponseWriter, content string, input, output int) {
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprintf(w, "data: {\"model\":\"local-test\",\"id\":\"private-provider-id\",\"choices\":[{\"delta\":{\"content\":%q},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":%d,\"completion_tokens\":%d}}\n\ndata: [DONE]\n\n", content, input, output)
}

func TestForkLocalModelIsExplicitAndIsolated(t *testing.T) {
	args := forkArgs(t, privateRecording)
	dir := filepath.Join(t.TempDir(), "fork")
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || r.URL.Path != "/v1/chat/completions" || r.Method != "POST" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Error("unexpected model request")
		}
		for _, private := range []string{"private-", "sha256:", `"tools":`, `"tool_choice":`, "failed"} {
			if bytes.Contains(body, []byte(private)) {
				t.Errorf("leaked %s", private)
			}
		}
		if !bytes.Contains(body, []byte(`"max_tokens":128`)) || !bytes.Contains(body, []byte("ok")) || !bytes.Contains(body, []byte("unknown")) {
			t.Error("missing budget or evidence", string(body))
		}
		checkpoint, err := os.ReadFile(filepath.Join(dir, "request.json"))
		if err != nil || !bytes.Contains(checkpoint, []byte(`"state":"SENDING"`)) || bytes.Contains(checkpoint, []byte("private-")) {
			t.Error("missing or unredacted pre-send entry", err)
		}
		forkEvent(w, `{"choice":2}`, 107, 8)
	}))
	defer srv.Close()
	t.Setenv("HARNESS_BENCH_MODEL_KEY", "private-key")
	t.Setenv("HARNESS_BENCH_MODEL_URL", srv.URL)
	t.Setenv("HARNESS_DATABASE_URL", "private-db")
	modelArgs := []string{"-local-model", "local-test", "-endpoint", srv.URL + "/v1/chat/completions", "-ledger", dir}
	if code, out, err := runFork(t, t.Context(), args); code != 0 || strings.Contains(out, "inference") || requests.Load() != 0 {
		t.Fatal(code, out, err)
	}
	if code, _, _ := runFork(t, t.Context(), append(args, modelArgs[2:]...)); code != 2 || requests.Load() != 0 {
		t.Fatal("implicit model call", code)
	}
	code, out, err := runFork(t, t.Context(), append(args, modelArgs...))
	if code != 0 || err != "" || strings.Contains(out, "private-") || requests.Load() != 1 {
		t.Fatal(code, out, err, requests.Load())
	}
	var report struct {
		Run       string `json:"sandbox_run"`
		Inference struct {
			State        string `json:"state"`
			Decision     string `json:"decision"`
			InputHash    string `json:"input_hash"`
			ResponseHash string `json:"response_hash"`
			Usage        struct {
				Input int `json:"input_tokens"`
			} `json:"usage"`
		} `json:"inference"`
	}
	if json.Unmarshal([]byte(out), &report) != nil || !cpkit.ValidID(report.Run) || report.Inference.State != "SUCCEEDED" || report.Inference.Decision == "" || report.Inference.InputHash == "" || report.Inference.ResponseHash == "" || report.Inference.Usage.Input != 107 {
		t.Fatal(out)
	}
	data, readErr := os.ReadFile(filepath.Join(dir, "result.json"))
	if readErr != nil || string(data) != out {
		t.Fatal("missing matching result", readErr)
	}
	if code, _, _ := runFork(t, t.Context(), append(args, modelArgs...)); code == 0 || requests.Load() != 1 {
		t.Fatal("reused ledger", code)
	}
}

func TestForkLocalModelRejectsNetworkAndMissingEvidence(t *testing.T) {
	args := forkArgs(t, privateRecording)
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1) }))
	defer srv.Close()
	for _, address := range []string{
		"http://localhost:1234/v1/chat/completions", "http://remote.invalid/v1/chat/completions",
		"http://private-user@127.0.0.1:1234/v1/chat/completions", srv.URL + "/admin",
		srv.URL + "/v1/chat/completions?key=private-key", srv.URL + "/v1/chat/completions#private-data",
	} {
		code, out, err := runFork(t, t.Context(), append(args, "-local-model", "local-test", "-endpoint", address, "-ledger", filepath.Join(t.TempDir(), "new")))
		if code == 0 || strings.Contains(out+err, "private-") {
			t.Errorf("URL accepted or leaked %d %s", code, err)
		}
	}
	valid := []string{"-local-model", "local-test", "-endpoint", srv.URL + "/v1/chat/completions", "-ledger", filepath.Join(t.TempDir(), "new")}
	for _, pair := range [][2]string{{"private-v1", ""}, {`"step_seq":2`, `"step_seq":0`}, {`"outcome":"ok"`, `"outcome":"in_progress"`}} {
		bad := forkArgs(t, strings.Replace(privateRecording, pair[0], pair[1], 1))
		if code, _, _ := runFork(t, t.Context(), append(bad, valid...)); code == 0 {
			t.Fatal("accepted invalid source", pair)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if code, _, _ := runFork(t, ctx, append(args, valid...)); code == 0 || requests.Load() != 0 {
		t.Fatal("provider reached", code, requests.Load())
	}
}

func TestForkLocalModelRetainsFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		send func(http.ResponseWriter, *http.Request)
	}{
		{"redirect", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/private-location", http.StatusTemporaryRedirect)
		}},
		{"wrongModel", func(w http.ResponseWriter, _ *http.Request) {
			fmt.Fprint(w, `data: {"model":"model.gguf","choices":[{"delta":{"content":"{\"choice\":2}"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5}}`, "\n\ndata: [DONE]\n\n")
		}},
		{"toolCall", func(w http.ResponseWriter, _ *http.Request) {
			fmt.Fprint(w, `data: {"model":"local-test","choices":[{"delta":{"tool_calls":[{"id":"private-id","index":0,"function":{"name":"private-write","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":100,"completion_tokens":15}}`, "\n\ndata: [DONE]\n\n")
		}},
		{"provider", func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "private-provider-error", 500) }},
		{"decision", func(w http.ResponseWriter, _ *http.Request) {
			forkEvent(w, `{"choice":1,"tool":"private-write"}`, 100, 10)
		}},
		{"duplicate", func(w http.ResponseWriter, _ *http.Request) { forkEvent(w, `{"choice":1,"choice":2}`, 100, 10) }},
		{"usage", func(w http.ResponseWriter, _ *http.Request) { forkEvent(w, `{"choice":2}`, 0, 0) }},
		{"overrun", func(w http.ResponseWriter, _ *http.Request) { forkEvent(w, `{"choice":2}`, 100, 129) }},
		{"body", func(w http.ResponseWriter, _ *http.Request) {
			fmt.Fprint(w, strings.Repeat("x", 512<<10), "\n")
			forkEvent(w, `{"choice":2}`, 100, 10)
		}},
		{"canceled", func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := forkArgs(t, privateRecording)
			var requests atomic.Int32
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				if tc.name == "canceled" {
					cancel()
				}
				tc.send(w, r)
			}))
			defer srv.Close()
			dir := filepath.Join(t.TempDir(), "fork")
			code, out, err := runFork(t, ctx, append(args, "-local-model", "local-test", "-endpoint", srv.URL+"/engines/v1/chat/completions", "-ledger", dir))
			data, readErr := os.ReadFile(filepath.Join(dir, "result.json"))
			if readErr != nil || code != 1 || requests.Load() != 1 || !strings.Contains(out, `"failure":`) || !strings.Contains(out, `"calls":`) || strings.Contains(out+err+string(data), "private-") || string(data) != out {
				t.Fatal(code, out, err, readErr)
			}
		})
	}
}

func TestForkModelRunnerPinnedDigest(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Docker Desktop Unix model socket")
	}
	dir, err := os.MkdirTemp("/tmp", "fork-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	sock := filepath.Join(dir, "inference.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	digest := cpkit.HashBytes([]byte("installed weights"))
	var sends atomic.Int32
	server := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /models":
			fmt.Fprintf(w, `[{"id":%q,"tags":["docker.io/ai/alpha:1"]}]`, digest)
		case "POST /engines/v1/chat/completions":
			sends.Add(1)
			var req struct{ Model string }
			if json.NewDecoder(r.Body).Decode(&req) != nil || req.Model != digest || r.Header.Get("Authorization") != "" {
				t.Error("model not pinned to local digest", req.Model)
			}
			fmt.Fprint(w, `data: {"model":"model.gguf","choices":[{"delta":{"content":"{\"choice\":2}"},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":5}}`, "\n\ndata: [DONE]\n\n")
		default:
			t.Errorf("unexpected model request %s", r.URL.Path)
		}
	})}
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	defer func() {
		_ = server.Close()
		if err := <-done; err != http.ErrServerClosed {
			t.Error(err)
		}
	}()
	args := forkArgs(t, privateRecording)
	for _, name := range []string{"ai/missing:1", "ai/alpha:1"} {
		code, out, stderr := runFork(t, t.Context(), append(args, "-local-model", name, "-model-socket", sock, "-ledger", filepath.Join(t.TempDir(), "ledger")))
		if name == "ai/missing:1" {
			if code != 1 || sends.Load() != 0 {
				t.Fatal("absent model was requested", code, stderr)
			}
			continue
		}
		if code != 0 || !strings.Contains(out, digest) || !strings.Contains(out, "model.gguf") || sends.Load() != 1 {
			t.Fatal(code, out, stderr)
		}
	}
}

func TestForkRejectsResultLedgerConflict(t *testing.T) {
	args := forkArgs(t, privateRecording)
	dir := filepath.Join(t.TempDir(), "new")
	result := filepath.Join(dir, "result.json")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := os.WriteFile(result, []byte("existing"), 0600); err != nil {
			t.Error(err)
		}
		forkEvent(w, `{"choice":3}`, 100, 9)
	}))
	defer srv.Close()
	code, out, stderr := runFork(t, t.Context(), append(args, "-local-model", "local-test", "-endpoint", srv.URL+"/v1/chat/completions", "-ledger", dir))
	data, err := os.ReadFile(result)
	if err != nil || code != 1 || string(data) != "existing" || !strings.Contains(out, "LEDGER_INCOMPLETE") || strings.Contains(out, "SUCCEEDED") {
		t.Fatal(code, out, stderr, err)
	}
}
