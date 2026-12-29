package workbench

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"
)

const probeBatchSize = 8

type fault int

const (
	healthy fault = iota
	unavailable
	intermittent
	corrupted
	unobservedShard
)

type httpFault struct {
	name                 string
	current, replacement fault
}

func (f httpFault) handler(badSlots int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		index, err := strconv.Atoi(r.URL.Query().Get("id"))
		if r.Method != http.MethodGet || r.URL.Path != "/checkout" || err != nil || index < 0 || index >= 4*probeBatchSize {
			http.Error(w, "invalid probe", http.StatusBadRequest)
			return
		}
		mode := f.current
		if r.URL.Query().Get("revision") == "previous" {
			mode = f.replacement
		}
		switch {
		case mode == unavailable, mode == intermittent && index%probeBatchSize < badSlots, mode == unobservedShard && index >= probeBatchSize:
			http.Error(w, "upstream unavailable", http.StatusServiceUnavailable)
		case mode == corrupted:
			_, _ = io.WriteString(w, "order:stale")
		default:
			_, _ = fmt.Fprintf(w, "order:%d", index)
		}
	})
}

type HTTPProbe struct {
	Requests    int `json:"requests"`
	BadStatus   int `json:"bad_status"`
	InvalidBody int `json:"invalid_body"`
}

func (p HTTPProbe) healthy() bool {
	return p.Requests == probeBatchSize && p.BadStatus == 0 && p.InvalidBody == 0
}

type httpProber struct {
	client    *http.Client
	endpoint  string
	latencies []float64
}

// The first shard supplies only status counters. Before and after scoring use
// two disjoint shards and independently validate the requested order ID.
func (p *httpProber) batch(ctx context.Context, shard int, previous bool) (HTTPProbe, error) {
	var result HTTPProbe
	for i := range probeBatchSize {
		index := shard*probeBatchSize + i
		endpoint := p.endpoint + "/checkout?id=" + strconv.Itoa(index)
		if previous {
			endpoint += "&revision=previous"
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return result, err
		}
		start := time.Now()
		res, err := p.client.Do(req)
		if err != nil {
			return result, err
		}
		body, readErr := io.ReadAll(io.LimitReader(res.Body, 128))
		if err := errors.Join(readErr, res.Body.Close()); err != nil {
			return result, err
		}
		p.latencies = append(p.latencies, float64(time.Since(start))/float64(time.Millisecond))
		result.Requests++
		if res.StatusCode != http.StatusOK {
			result.BadStatus++
		} else if string(body) != "order:"+strconv.Itoa(index) {
			result.InvalidBody++
		}
	}
	return result, nil
}

func runHTTPTrial(ctx context.Context, f httpFault, badSlots int, opts BlindOptions) (trial BlindTrial, elapsed time.Duration, times []float64, err error) {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return trial, 0, nil, err
	}
	server := &http.Server{Handler: f.handler(badSlots), ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, IdleTimeout: 3 * time.Second, MaxHeaderBytes: 4096}
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	defer func() {
		err = errors.Join(err, server.Close())
		if serveErr := <-done; !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}
	}()
	client := &http.Client{Transport: &http.Transport{MaxConnsPerHost: 1, IdleConnTimeout: 3 * time.Second}, Timeout: 2 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	prober := &httpProber{client: client, endpoint: "http://" + ln.Addr().String()}
	visible, err := prober.batch(ctx, 0, false)
	if err != nil {
		return trial, 0, nil, err
	}
	before, err := prober.batch(ctx, 1, false)
	if err != nil {
		return trial, 0, nil, err
	}
	observed := float64(visible.BadStatus) / float64(visible.Requests)
	c, d := blindWork(observed)
	c.Evidence = []Evidence{{
		SourceType: "metric", SourceRef: "gateway://checkout", TrustTier: "T3", Quality: "valid",
		Summary: fmt.Sprintf("After deployment, %d out of %d checkout requests returned HTTP errors (%g%%).", visible.BadStatus, visible.Requests, observed*100),
	}}
	req, err := d.prompt(c)
	if err != nil {
		return trial, 0, nil, err
	}
	run, decision, err := d.run(ctx, opts.Model, c.Tenant, opts.Generator, req, true)
	if err != nil {
		return trial, 0, nil, err
	}

	// Observe the alternative only after sealing the model's choice. The
	// runner applies its measured status rate only upon simulated dispatch.
	candidate, err := prober.batch(ctx, 0, true)
	if err != nil {
		return trial, 0, nil, err
	}
	failures, total := candidate.BadStatus, candidate.Requests
	if opts.Business {
		// Use a distinct validation shard. Scoring traffic never feeds the Work.
		other, err := prober.batch(ctx, 3, true)
		if err != nil {
			return trial, 0, nil, err
		}
		failures += candidate.InvalidBody + other.BadStatus + other.InvalidBody
		total += other.Requests
	}
	c.Actions[0].Metrics = []MetricEffect{{Source: c.Metrics[0].Source, Query: c.Metrics[0].Query, V: float64(failures) / float64(total)}}
	c.Runs = []ScriptedRun{run}
	res, err := (&Runner{}).Run(ctx, c)
	if err != nil {
		return trial, 0, nil, err
	}
	after, err := prober.batch(ctx, 2, res.actionsApplied[blindAction])
	if err != nil {
		return trial, 0, nil, err
	}
	trial = scoreBlind(f.name, before, after, res, decision)
	trial.ObservedErrorRate = observed
	return trial, decision.Elapsed, prober.latencies, nil
}
