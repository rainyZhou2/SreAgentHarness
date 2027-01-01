package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go-sre-harness/internal/loadgen"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var c loadgen.Config
	flag.StringVar(&c.Target, "target", "", "HTTPS origin")
	flag.StringVar(&c.Run, "run", "", "unique load test identifier")
	flag.StringVar(&c.Tenant, "tenant", "", "expected authenticated test tenant")
	flag.StringVar(&c.Work, "work", "", "read and verify the timeline of this Work instead of ingesting events")
	flag.BoolVar(&c.Async, "async", false, "require acknowledged asynchronous event admission")
	flag.StringVar(&c.Source, "source", "", "authorized event source ID")
	flag.StringVar(&c.Type, "type", "", "event type")
	flag.StringVar(&c.Subject, "subject", "", "test subject reference")
	flag.Int64Var(&c.Rate, "rate", 1, "scheduled operations per second")
	flag.Int64Var(&c.Repeat, "repeat", 1, "consecutive deliveries of each event")
	flag.Int64Var(&c.RedeliverEvery, "redeliver-every", 0, "replay each Nth unique event once within the scheduled rate")
	flag.Int64Var(&c.SubjectSpan, "subject-span", 0, "append /0, /1, ... to the subject, rotating every N unique events")
	flag.BoolVar(&c.ExpectWork, "expect-work", false, "require a processed receipt linked to a Work")
	flag.DurationVar(&c.Duration, "duration", time.Minute, "open-loop duration")
	flag.DurationVar(&c.Timeout, "timeout", 15*time.Second, "per-operation deadline including confirmation")
	flag.DurationVar(&c.ReadDelay, "read-delay", 0, "delay after a durable frame")
	flag.Int64Var(&c.ReconnectEvery, "reconnect-every", 0, "reconnect after this many frames")
	flag.IntVar(&c.Concurrency, "concurrency", 16, "maximum concurrent admissions or streams")
	flag.DurationVar(&c.QueueDelay, "queue-delay", 0, "size the pending event queue by a planned arrival interval (0 uses concurrency)")
	flag.IntVar(&c.BatchSize, "batch-size", 1, "maximum async events per signed request (1..64, 5ms collection window)")
	flag.Int64Var(&c.BatchRate, "batch-rate", 0, "signed batch arrivals per second (0 for individual event arrivals)")
	flag.Int64Var(&c.RecoveryRate, "recovery-rate", 0, "lower delivery rate after the initial window, at the same batch cadence")
	flag.Int64Var(&c.RecoverySeconds, "recovery-seconds", 0, "seconds to continue at the recovery rate")
	flag.IntVar(&c.EventBytes, "event-bytes", 0, "encoded event size including JSON padding, excluding batch framing")
	flag.IntVar(&c.VerifyConcurrency, "verify-concurrency", 0, "independent event confirmation workers (default min(concurrency,32))")
	path := flag.String("samples", "", "new private JSONL file for per-operation timings")
	compress := flag.Bool("gzip-samples", false, "stream the sample file through gzip")
	flag.Parse()
	if *compress && *path == "" {
		return errors.New("gzip-samples requires samples")
	}
	if c.BatchSize < 1 {
		return errors.New("batch-size must be positive")
	}
	if flag.NArg() != 0 {
		return errors.New("unexpected arguments")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var dest io.Writer
	var finish func() error
	if *path != "" {
		f, err := os.OpenFile(*path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		buf := bufio.NewWriterSize(f, 256<<10)
		dest = buf
		finish = func() error { return errors.Join(buf.Flush(), f.Sync(), f.Close()) }
		if *compress {
			writer, err := gzip.NewWriterLevel(buf, gzip.BestSpeed)
			if err != nil {
				return errors.Join(err, finish())
			}
			dest = writer
			closeFile := finish
			finish = func() error { return errors.Join(writer.Close(), closeFile()) }
		}
	}
	report, err := loadgen.RunSigned(ctx, c, os.Getenv("HARNESS_LOAD_TOKEN"), os.Getenv("HARNESS_LOAD_SOURCE_KEY"), dest)
	if finish != nil {
		err = errors.Join(err, finish())
	}
	if report.Planned > 0 {
		err = errors.Join(err, json.NewEncoder(os.Stdout).Encode(report))
	}
	if err != nil {
		return err
	}
	if report.Verified != report.Planned {
		return errors.New("unverified or missed operations")
	}
	return nil
}
