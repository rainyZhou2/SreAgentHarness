package main

import (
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

	"go-sre-harness/internal/workbench"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("harness-coverage", flag.ContinueOnError)
	dir := flags.String("suite", "bench/public", "public read-only investigation suite")
	mode := flags.String("mode", "report", "report or inputs")
	plan := flags.String("adapter", "", "predeclared adapter metadata JSON")
	source := flags.String("source", "", "adapter source file for digest verification")
	results := flags.String("results", "", "adapter observation array JSON")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *mode != "inputs" && *mode != "report" || (*plan == "") != (*source == "") || *results != "" && (*plan == "" || *mode == "inputs") {
		return errors.New("expected report or inputs, matching -adapter and -source, and results only for a report with an adapter")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	suite, err := workbench.LoadCoverage(*dir)
	if err != nil {
		return err
	}
	var a workbench.CoverageAdapter
	if *plan != "" {
		a, err = workbench.LoadCoverageAdapter(*plan, *source)
		if err != nil {
			return err
		}
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	if *mode == "inputs" {
		var b workbench.CoverageBatch
		if *plan != "" {
			b, err = suite.AdapterInputs(ctx, a)
		} else {
			b, err = suite.Inputs(ctx)
		}
		if err != nil {
			return err
		}
		return encoder.Encode(b)
	}
	var rows []workbench.CoverageObservation
	if *results != "" {
		rows, err = workbench.LoadCoverageResults(*results)
		if err != nil {
			return err
		}
	}
	report, err := suite.Compare(ctx, a, rows)
	if err != nil {
		return err
	}
	return encoder.Encode(report)
}
