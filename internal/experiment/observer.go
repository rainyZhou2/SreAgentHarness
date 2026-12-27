package experiment

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
)

type Observer struct {
	config Config
	hash   string
	client *http.Client
	token  string
	store  ledger
	active chan struct{}
}

func Open(ctx context.Context, c Config, client *http.Client, token, path string) (*Observer, error) {
	if !c.valid() || client == nil || len(token) < 24 || len(token) > 8192 || strings.ContainsAny(token, " \r\n\t") || path == "" || path == ":memory:" {
		return nil, errInvalid
	}
	c.Variants = slices.Clone(c.Variants)
	for i := range c.Variants {
		c.Variants[i].URLs = slices.Clone(c.Variants[i].URLs)
	}
	store, err := openLedger(ctx, path)
	if err != nil {
		return nil, err
	}
	cl := *client
	cl.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Observer{config: c, hash: cpkit.MustHash(c), client: &cl, token: token, store: store, active: make(chan struct{}, 1)}, nil
}

func (o *Observer) Close() error { return o.store.db.Close() }

func (o *Observer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	switch r.URL.Path {
	case "/healthz":
		w.WriteHeader(200)
		return
	case "/readyz":
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if o.store.db.PingContext(ctx) != nil {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
		return
	}
	if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+o.token)) != 1 || len(r.Header.Values("Authorization")) != 1 {
		w.WriteHeader(401)
		return
	}
	if r.Method != "POST" || !strings.HasPrefix(r.URL.Path, "/v1/") || len(r.Header.Values("Idempotency-Key")) != 1 || r.URL.RawQuery != "" {
		w.WriteHeader(400)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		w.WriteHeader(413)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/v1/")
	key := r.Header.Get("Idempotency-Key")
	op, err := o.prepare(path, key, raw)
	if err != nil {
		w.WriteHeader(403)
		return
	}
	select {
	case o.active <- struct{}{}:
		defer func() { <-o.active }()
	default:
		w.WriteHeader(429)
		return
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), 22*time.Second)
	defer cancel()
	data, err := o.execute(ctx, path, key, op)
	status := 200
	switch {
	case errors.Is(err, errConflict):
		status = 409
	case errors.Is(err, errInvalid):
		status = 422
	case err != nil:
		status = 503
	}
	slog.InfoContext(ctx, "experiment request", "operation", path, "status", status, "elapsed_ms", time.Since(start).Milliseconds(), "request_id", key)
	if err != nil {
		w.WriteHeader(status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(struct {
		Key    string          `json:"idempotency_key"`
		Result json.RawMessage `json:"result"`
	}{key, data}); err != nil {
		slog.WarnContext(ctx, "receipt delivery interrupted", "request_id", key)
	}
}

func (o *Observer) execute(ctx context.Context, path, key string, op operation) (json.RawMessage, error) {
	hash := cpkit.MustHash([]string{o.hash, path, cpkit.MustHash(op.body)})
	prior, run, err := o.store.reserve(ctx, key, hash, op.fence, path == "replay")
	if err != nil || !run {
		return prior, err
	}
	result, err := op.run(ctx, prior)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(result)
	if err != nil {
		return nil, err
	}
	return data, o.store.finish(ctx, key, op.fence, data)
}
