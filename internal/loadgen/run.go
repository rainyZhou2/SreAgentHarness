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
	Async             bool          `json:"async,omitempty"`
	Target            string        `json:"target"`
	Tenant            string        `json:"tenant"`
	Run               string        `json:"run"`
	Rate              int64         `json:"rate"`
	Duration          time.Duration `json:"duration_ns"`
	Concurrency       int           `json:"concurrency"`
	QueueDelay        time.Duration `json:"queue_delay_ns,omitempty"`
	VerifyConcurrency int           `json:"verify_concurrency,omitempty"`
	BatchSize         int           `json:"batch_size,omitempty"`
	BatchRate         int64         `json:"batch_rate,omitempty"`
	RecoveryRate      int64         `json:"recovery_rate,omitempty"`
	RecoverySeconds   int64         `json:"recovery_seconds,omitempty"`
	EventBytes        int           `json:"event_bytes,omitempty"`
	Timeout           time.Duration `json:"timeout_ns"`
	Work              string        `json:"work,omitempty"`
	ReadDelay         time.Duration `json:"read_delay_ns,omitempty"`
	ReconnectEvery    int64         `json:"reconnect_every,omitempty"`
	Source            string        `json:"source,omitempty"`
	Subject           string        `json:"subject,omitempty"`
	Type              string        `json:"type,omitempty"`
	Repeat            int64         `json:"repeat,omitempty"`
	SubjectSpan       int64         `json:"subject_span,omitempty"`
	RedeliverEvery    int64         `json:"redeliver_every,omitempty"`
	ExpectWork        bool          `json:"expect_work,omitempty"`
}

var key = regexp.MustCompile("^[a-zA-Z0-9_-][a-zA-Z0-9_.:-]{0,199}$")

func (c Config) validate() error {
	u, err := url.Parse(c.Target)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Scheme != "https" && !(u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback()) {
		return errors.New("target must be an HTTPS origin or a loopback HTTP origin")
	}
	if !key.MatchString(c.Run) || len(c.Run) > 128 || !key.MatchString(c.Tenant) || c.Rate < 1 || c.Rate > 100000 || c.Duration <= 0 || c.Duration > 48*time.Hour || c.Timeout <= 0 || c.Timeout > time.Hour || c.Concurrency < 1 || c.Concurrency > 4096 || c.VerifyConcurrency < 0 || c.VerifyConcurrency > 4096 {
		return errors.New("invalid identity or load bounds")
	}
	if c.QueueDelay < 0 || c.QueueDelay > c.Timeout || c.Rate*int64(c.QueueDelay) > maxPendingChecks*int64(time.Second) {
		return errors.New("queue-delay exceeds the deadline or the 65536 event queue budget")
	}
	if c.BatchSize < 0 || c.BatchSize > 64 || c.EventBytes < 0 || c.EventBytes > 1<<20 ||
		c.BatchSize > 1 && (!c.Async || c.EventBytes*c.BatchSize+c.BatchSize+1 > 1<<20) {
		return errors.New("invalid event batch size or body size")
	}
	if c.BatchRate != 0 && (c.BatchRate < int64(time.Second/maxBatchWait) || c.BatchRate > c.Rate/2 ||
		c.Rate%c.BatchRate != 0 || c.Rate/c.BatchRate > int64(c.BatchSize) ||
		int64(c.Duration%time.Second)*c.BatchRate%int64(time.Second) != 0) {
		return errors.New("batch-rate requires at least 200 whole batches/s, 2..batch-size events each and a whole number of batches")
	}
	if c.RecoveryRate != 0 || c.RecoverySeconds != 0 {
		if c.BatchRate == 0 || c.RecoveryRate < 2*c.BatchRate || c.RecoveryRate >= c.Rate ||
			c.RecoveryRate%c.BatchRate != 0 || c.RecoverySeconds < 1 || c.RecoverySeconds > int64((48*time.Hour-c.Duration)/time.Second) {
			return errors.New("recovery requires a lower whole-batch rate and a positive duration within the 48 hour limit")
		}
	}
	if c.SubjectSpan < 0 || c.RedeliverEvery < 0 || c.RedeliverEvery > 1_000_000 || c.RedeliverEvery != 0 && c.Repeat > 1 {
		return errors.New("invalid subject rotation or redelivery settings")
	}
	if c.Work != "" {
		if c.SubjectSpan != 0 || c.RedeliverEvery != 0 || c.ExpectWork {
			return errors.New("event delivery options are not supported with streams")
		}
		if c.QueueDelay != 0 || c.BatchSize > 1 || c.EventBytes != 0 || c.Async || c.VerifyConcurrency != 0 || !key.MatchString(c.Work) || c.ReadDelay < 0 || c.ReadDelay > c.Timeout || c.ReconnectEvery < 0 || c.Source != "" || c.Subject != "" || c.Type != "" || c.Repeat > 1 {
			return errors.New("invalid stream workload")
		}
	} else if !key.MatchString(c.Source) || !key.MatchString(c.Type) || len(c.Subject) == 0 || len(c.Subject) > 512 || c.Repeat < 0 || c.Repeat > 10000 || c.ReadDelay != 0 || c.ReconnectEvery != 0 {
		return errors.New("invalid event workload")
	}
	return nil
}

type Sample struct {
	SentNS        int64      `json:"sent_ns"`
	WrittenNS     int64      `json:"written_ns,omitempty"`
	AdmittedNS    int64      `json:"admitted_ns,omitempty"`
	FinishedNS    int64      `json:"finished_ns"`
	RequestStatus int        `json:"request_status,omitempty"`
	RequestSize   int        `json:"request_events,omitempty"`
	Index         int64      `json:"index"`
	Scheduled     time.Time  `json:"scheduled"`
	Sent          time.Time  `json:"sent"`
	Written       *time.Time `json:"written,omitempty"`
	Admitted      *time.Time `json:"admitted,omitempty"`
	Finished      time.Time  `json:"finished"`
	Event         string     `json:"event,omitempty"`
	Inbox         string     `json:"inbox,omitempty"`
	Work          string     `json:"work,omitempty"`
	Decision      string     `json:"decision,omitempty"`
	Duplicate     bool       `json:"duplicate,omitempty"`
	Frames        int64      `json:"frames,omitempty"`
	Status        int        `json:"status"`
	Failure       string     `json:"failure,omitempty"`
}

// JSON timestamps cannot retain the monotonic reading used by the scheduler.
func (s *Sample) recordOffsets(start time.Time) {
	s.SentNS = s.Sent.Sub(start).Nanoseconds()
	if s.Written != nil {
		s.WrittenNS = s.Written.Sub(start).Nanoseconds()
	}
	if s.Admitted != nil {
		s.AdmittedNS = s.Admitted.Sub(start).Nanoseconds()
	}
	s.FinishedNS = s.Finished.Sub(start).Nanoseconds()
}

type Report struct {
	Config          Config           `json:"config"`
	Started         time.Time        `json:"started"`
	Finished        time.Time        `json:"finished"`
	Requests        int64            `json:"requests,omitempty"`
	RequestStatuses map[int]int64    `json:"request_status,omitempty"`
	Written         int64            `json:"written"`
	Writes          int64            `json:"written_requests"`
	WrittenLate     int64            `json:"written_after_window"`
	WrittenLag      *Latency         `json:"write_lag_ms"`
	AfterWindow     int64            `json:"sent_after_window"`
	Planned         int64            `json:"planned"`
	Sent            int64            `json:"sent"`
	Missed          int64            `json:"missed"`
	Accepted        int64            `json:"accepted"`
	Duplicates      int64            `json:"duplicates"`
	Verified        int64            `json:"verified"`
	Failures        map[string]int64 `json:"failures"`
	Statuses        map[int]int64    `json:"status"`
	Lag             *Latency         `json:"send_lag_ms"`
	Intake          *Latency         `json:"intake_ms"`
	Confirmation    *Latency         `json:"confirmation_ms"`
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
	count := c.planned()
	if c.Work == "" {
		last := c.event(count - 1)
		if len(last.subject) > 512 {
			return Report{}, errors.New("subject exceeds 512 bytes after rotation")
		}
		if _, err := c.encodeEvent(last, time.Unix(0, 1).UTC()); err != nil {
			return Report{}, err
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if c.Work == "" && c.VerifyConcurrency == 0 {
		c.VerifyConcurrency = min(32, c.Concurrency)
	}
	connections := c.Concurrency + c.VerifyConcurrency
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = connections
	transport.MaxIdleConns = connections
	transport.MaxConnsPerHost = connections
	defer transport.CloseIdleConnections()
	hc := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	r := Report{Config: c, Planned: count, RequestStatuses: map[int]int64{}, Failures: map[string]int64{}, Statuses: map[int]int64{}}
	var lag, writtenLag, intake, confirmation histogram
	var writeErr error
	cl := client{Config: c, token: token, sourceKey: sourceKey, http: hc}
	results := cl.startWorkers(ctx, count)
	r.Started = cl.start
	out := json.NewEncoder(samples)
	for s := range results {
		r.Sent++
		windowEnd := r.Started.Add(c.windowEnd(s.Index))
		if s.RequestSize > 0 {
			r.Requests++
			r.RequestStatuses[s.RequestStatus]++
		}
		if s.Written != nil {
			r.Written++
			if s.RequestSize > 0 {
				r.Writes++
			}
			writtenLag.add(s.Written.Sub(s.Scheduled))
			if !s.Written.Before(windowEnd) {
				r.WrittenLate++
			}
		}
		if !s.Sent.Before(windowEnd) {
			r.AfterWindow++
		}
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
			s.recordOffsets(r.Started)
			writeErr = out.Encode(s)
			if writeErr != nil {
				cancel()
			}
		}
	}
	r.Missed = r.Planned - r.Sent
	r.Finished = time.Now()
	r.WrittenLag = writtenLag.latency()
	r.Lag, r.Intake, r.Confirmation = lag.latency(), intake.latency(), confirmation.latency()
	return r, errors.Join(writeErr, ctx.Err())
}

const (
	maxPendingChecks = 65536
	maxBatchWait     = 5 * time.Millisecond
)

func (c Config) senderCapacity(count, width int64) int {
	if c.QueueDelay == 0 {
		return c.Concurrency
	}
	queued := (c.Rate*int64(c.QueueDelay) + int64(time.Second) - 1) / int64(time.Second)
	return int((min(count, queued) + width - 1) / width)
}

func (c Config) initialCount() int64 {
	return int64(c.Duration/time.Second)*c.Rate + (int64(c.Duration%time.Second)*c.Rate+999999999)/1000000000
}

func (c Config) planned() int64 {
	return c.initialCount() + c.RecoveryRate*c.RecoverySeconds
}

func (c Config) windowEnd(index int64) time.Duration {
	if c.RecoveryRate > 0 && index >= c.initialCount() {
		return c.Duration + time.Duration(c.RecoverySeconds)*time.Second
	}
	return c.Duration
}

func (c Config) batchWidth() int64 {
	if c.BatchRate > 0 {
		return c.Rate / c.BatchRate
	}
	return min(int64(max(c.BatchSize, 1)), c.Rate*int64(maxBatchWait)/int64(time.Second)+1)
}

func (c *client) startWorkers(ctx context.Context, count int64) <-chan Sample {
	width := c.batchWidth()
	jobs := make(chan []Sample, c.senderCapacity(count, width))
	results := make(chan Sample, c.Concurrency)
	var senders, verifiers sync.WaitGroup
	var checks receiptQueue
	if c.Work == "" {
		capacity := min(count, max(int64(c.Concurrency)*2, min(c.Rate*int64(c.Timeout/time.Second+1), maxPendingChecks)))
		limit := int((capacity+width-1)/width) + c.VerifyConcurrency
		checks = receiptQueue{groups: make(chan []Sample, limit), slots: make(chan struct{}, limit)}
		for range c.VerifyConcurrency {
			verifiers.Go(func() { c.verifyReceipts(ctx, checks, results) })
		}
	}
	for range c.Concurrency {
		senders.Go(func() {
			for group := range jobs {
				if ctx.Err() != nil {
					return
				}
				c.deliver(ctx, group, checks, results)
			}
		})
	}
	c.start = time.Now()
	go func() {
		c.schedule(ctx, count, width, jobs)
		close(jobs)
		senders.Wait()
		if checks.groups != nil {
			close(checks.groups)
		}
		verifiers.Wait()
		close(results)
	}()
	return results
}

func (c *client) schedule(ctx context.Context, count, width int64, jobs chan<- []Sample) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for first := int64(0); first < count && ctx.Err() == nil; first += width {
		if c.RecoveryRate > 0 && first == c.initialCount() {
			width = c.RecoveryRate / c.BatchRate
		}
		n := min(width, count-first)
		if delay := time.Until(c.scheduled(first + n - 1)); delay > 0 {
			timer.Reset(delay)
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
		}
		group := make([]Sample, n)
		for j := range group {
			idx := first + int64(j)
			group[j] = Sample{Index: idx, Scheduled: c.scheduled(idx)}
		}
		select {
		case jobs <- group:
		default:
		}
	}
}

func (c *client) deliver(ctx context.Context, group []Sample, checks receiptQueue, results chan<- Sample) {
	sent := time.Now()
	for i := range group {
		group[i].Sent = sent
	}
	op, stop := context.WithDeadline(ctx, sent.Add(c.Timeout))
	if c.Work != "" {
		s := &group[0]
		s.Failure = c.stream(op, s)
		finish(op, s)
		stop()
		results <- *s
		return
	}
	c.ingest(op, group)
	stop()
	pending := group[:0]
	for _, s := range group {
		if s.Admitted == nil {
			results <- s
		} else {
			pending = append(pending, s)
		}
	}
	if len(pending) == 0 {
		return
	}
	if !checks.submit(pending) {
		for _, s := range pending {
			s.Failure = "verification_overloaded"
			s.Finished = time.Now()
			results <- s
		}
	}
}

func finish(ctx context.Context, s *Sample) {
	s.Finished = time.Now()
	if deadline, ok := ctx.Deadline(); ctx.Err() != nil || ok && s.Finished.After(deadline) {
		s.Failure = "timeout_or_cancelled"
	}
}

func (c *client) scheduled(i int64) time.Time {
	if c.RecoveryRate > 0 && i >= c.initialCount() {
		offset := i - c.initialCount()
		batch := offset / (c.RecoveryRate / c.BatchRate)
		return c.start.Add(c.Duration + time.Duration(batch*int64(time.Second)/c.BatchRate))
	}
	if c.BatchRate > 0 {
		i -= i % c.batchWidth()
	}
	return c.start.Add(time.Duration(i/c.Rate)*time.Second + time.Duration((i%c.Rate)*int64(time.Second)/c.Rate))
}
