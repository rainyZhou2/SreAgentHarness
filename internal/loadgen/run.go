package loadgen

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"sync"
	"time"
)

type Config struct {
	Async          bool          `json:"async,omitempty"`
	Target         string        `json:"target"`
	Tenant         string        `json:"tenant"`
	Run            string        `json:"run"`
	Rate           int64         `json:"rate"`
	Duration       time.Duration `json:"duration_ns"`
	Concurrency    int           `json:"concurrency"`
	Timeout        time.Duration `json:"timeout_ns"`
	Work           string        `json:"work,omitempty"`
	ReadDelay      time.Duration `json:"read_delay_ns,omitempty"`
	ReconnectEvery int64         `json:"reconnect_every,omitempty"`
	Source         string        `json:"source,omitempty"`
	Subject        string        `json:"subject,omitempty"`
	Type           string        `json:"type,omitempty"`
	Repeat         int64         `json:"repeat,omitempty"`
}

var key = regexp.MustCompile("^[a-zA-Z0-9_-][a-zA-Z0-9_.:-]{0,199}$")

func (c Config) validate() error {
	u, err := url.Parse(c.Target)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Scheme != "https" && !(u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback()) {
		return errors.New("target must be an HTTPS origin or a loopback HTTP origin")
	}
	if !key.MatchString(c.Run) || len(c.Run) > 128 || !key.MatchString(c.Tenant) || c.Rate < 1 || c.Rate > 100000 || c.Duration <= 0 || c.Duration > 48*time.Hour || c.Timeout <= 0 || c.Timeout > time.Hour || c.Concurrency < 1 || c.Concurrency > 4096 {
		return errors.New("invalid identity or load bounds")
	}
	if c.Work != "" {
		if c.Async || !key.MatchString(c.Work) || c.ReadDelay < 0 || c.ReadDelay > c.Timeout || c.ReconnectEvery < 0 || c.Source != "" || c.Subject != "" || c.Type != "" || c.Repeat > 1 {
			return errors.New("invalid stream workload")
		}
	} else if !key.MatchString(c.Source) || !key.MatchString(c.Type) || len(c.Subject) == 0 || len(c.Subject) > 512 || c.Repeat < 0 || c.Repeat > 10000 || c.ReadDelay != 0 || c.ReconnectEvery != 0 {
		return errors.New("invalid event workload")
	}
	return nil
}

type Sample struct {
	Index     int64      `json:"index"`
	Scheduled time.Time  `json:"scheduled"`
	Sent      time.Time  `json:"sent"`
	Admitted  *time.Time `json:"admitted,omitempty"`
	Finished  time.Time  `json:"finished"`
	Event     string     `json:"event,omitempty"`
	Inbox     string     `json:"inbox,omitempty"`
	Work      string     `json:"work,omitempty"`
	Duplicate bool       `json:"duplicate,omitempty"`
	Frames    int64      `json:"frames,omitempty"`
	Status    int        `json:"status"`
	Failure   string     `json:"failure,omitempty"`
}

type Report struct {
	Config       Config           `json:"config"`
	Started      time.Time        `json:"started"`
	Finished     time.Time        `json:"finished"`
	Planned      int64            `json:"planned"`
	Sent         int64            `json:"sent"`
	Missed       int64            `json:"missed"`
	Accepted     int64            `json:"accepted"`
	Duplicates   int64            `json:"duplicates"`
	Verified     int64            `json:"verified"`
	Failures     map[string]int64 `json:"failures"`
	Statuses     map[int]int64    `json:"status"`
	Lag          *Latency         `json:"send_lag_ms"`
	Intake       *Latency         `json:"intake_ms"`
	Confirmation *Latency         `json:"confirmation_ms"`
}

type Latency struct {
	N   int64 `json:"n"`
	P50 int64 `json:"p50"`
	P95 int64 `json:"p95"`
	P99 int64 `json:"p99"`
	Max int64 `json:"max"`
}

type histogram struct {
	count   int64
	max     int64
	buckets [60001]int64
}

func (h *histogram) add(d time.Duration) {
	ms := int64((d + time.Millisecond - 1) / time.Millisecond)
	h.buckets[min(max(ms, 0), 60000)]++
	h.count++
	h.max = max(h.max, ms)
}

func (h *histogram) latency() *Latency {
	if h.count == 0 {
		return nil
	}
	percentile := func(p int64) int64 {
		want := (h.count*p + 99) / 100
		for i, n := range h.buckets {
			want -= n
			if want <= 0 && i < 60000 {
				return int64(i)
			}
		}
		return h.max
	}
	return &Latency{h.count, percentile(50), percentile(95), percentile(99), h.max}
}

type client struct {
	Config
	token     string
	sourceKey string
	http      *http.Client
	start     time.Time
}

func Run(ctx context.Context, c Config, token string, samples io.Writer) (Report, error) {
	return RunSigned(ctx, c, token, "", samples)
}

func RunSigned(ctx context.Context, c Config, token, sourceKey string, samples io.Writer) (Report, error) {
	if err := c.validate(); err != nil {
		return Report{}, err
	}
	if token == "" {
		return Report{}, errors.New("missing bearer token")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = c.Concurrency
	transport.MaxIdleConns = c.Concurrency
	transport.MaxConnsPerHost = c.Concurrency
	defer transport.CloseIdleConnections()
	hc := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	count := int64(c.Duration/time.Second)*c.Rate + (int64(c.Duration%time.Second)*c.Rate+999999999)/1000000000
	r := Report{Config: c, Planned: count, Failures: map[string]int64{}, Statuses: map[int]int64{}}
	var lag, intake, confirmation histogram
	var writeErr error
	jobs := make(chan Sample, c.Concurrency)
	results := make(chan Sample, c.Concurrency)
	cl := client{Config: c, token: token, sourceKey: sourceKey, http: hc}
	var workers sync.WaitGroup
	for range c.Concurrency {
		workers.Go(func() {
			for s := range jobs {
				if ctx.Err() != nil {
					return
				}
				op, stop := context.WithTimeout(ctx, c.Timeout)
				s.Sent = time.Now()
				if c.Work == "" {
					s.Failure = cl.ingest(op, &s)
				} else {
					s.Failure = cl.stream(op, &s)
				}
				s.Finished = time.Now()
				if op.Err() != nil && s.Failure != "" {
					s.Failure = "timeout_or_cancelled"
				}
				stop()
				results <- s
			}
		})
	}
	cl.start = time.Now()
	r.Started = cl.start
	go func() {
		defer close(results)
		defer workers.Wait()
		defer close(jobs)
		timer := time.NewTimer(0)
		defer timer.Stop()
		for i := int64(0); i < count && ctx.Err() == nil; i++ {
			due := cl.scheduled(i)
			if d := time.Until(due); d > 0 {
				timer.Reset(d)
				select {
				case <-ctx.Done():
					return
				case <-timer.C:
				}
			}
			select {
			case jobs <- Sample{Index: i, Scheduled: due}:
			default:
			}
		}
	}()
	out := json.NewEncoder(samples)
	for s := range results {
		r.Sent++
		lag.add(s.Sent.Sub(s.Scheduled))
		r.Statuses[s.Status]++
		if s.Admitted != nil {
			r.Accepted++
			intake.add(s.Admitted.Sub(s.Sent))
		}
		if s.Duplicate {
			r.Duplicates++
		}
		if s.Failure != "" {
			r.Failures[s.Failure]++
		} else {
			r.Verified++
			confirmation.add(s.Finished.Sub(s.Sent))
		}
		if samples != nil && writeErr == nil {
			writeErr = out.Encode(s)
			if writeErr != nil {
				cancel()
			}
		}
	}
	r.Missed = r.Planned - r.Sent
	r.Finished = time.Now()
	r.Lag, r.Intake, r.Confirmation = lag.latency(), intake.latency(), confirmation.latency()
	return r, errors.Join(writeErr, ctx.Err())
}

func (c *client) scheduled(i int64) time.Time {
	return c.start.Add(time.Duration(i/c.Rate)*time.Second + time.Duration((i%c.Rate)*int64(time.Second)/c.Rate))
}
