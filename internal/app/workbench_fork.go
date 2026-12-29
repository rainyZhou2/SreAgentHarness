package app

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"go-sre-harness/internal/workbench"
)

func workBenchFork(ctx context.Context, args []string, out, stderr io.Writer) int {
	fs := flag.NewFlagSet("fork", flag.ContinueOnError)
	fs.SetOutput(stderr)
	digest := fs.String("digest", "", "expected recording digest")
	step := fs.Int64("step", -1, "committed cutoff step")
	against := fs.String("against", "", "comparison recording")
	other := fs.String("other-digest", "", "comparison digest")
	html := fs.Bool("html", false, "render local HTML")
	model := fs.String("local-model", "", "opt in to one read-only local model review")
	endpoint := fs.String("endpoint", "", "loopback chat completions URL")
	socket := fs.String("model-socket", "", "absolute path to the Docker Model Runner socket")
	ledger := fs.String("ledger", "", "fresh local model ledger directory")
	if len(args) == 0 || fs.Parse(args[1:]) != nil || fs.NArg() != 0 || (*against == "") != (*other == "") || *digest == "" || *step < 0 ||
		(*model == "") != (*ledger == "") || (*model == "") != (*endpoint == "" && *socket == "") || *endpoint != "" && *socket != "" {
		fmt.Fprintln(stderr, workBenchUsage)
		return 2
	}
	read := func(path string) ([]byte, error) {
		if path == "" {
			return nil, nil
		}
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		st, err := f.Stat()
		if err != nil || !st.Mode().IsRegular() || st.Size() > 16<<20 {
			return nil, errors.New("expected a recording file up to 16 MiB")
		}
		return io.ReadAll(io.LimitReader(f, (16<<20)+1))
	}
	raw, err := read(args[0])
	var second []byte
	if err == nil {
		second, err = read(*against)
	}
	if err == nil {
		var fork workbench.ForkReport
		fork, err = workbench.ForkRecording(raw, *digest, *step, second, *other)
		if err == nil && *model != "" {
			err = reviewFork(ctx, &fork, *model, *endpoint, *socket, *ledger)
		}
		if err == nil || fork.Inference != nil {
			if *html {
				err = errors.Join(err, fork.HTML(out))
			} else {
				err = errors.Join(err, json.NewEncoder(out).Encode(fork))
			}
		}
	}
	if err != nil {
		fmt.Fprintln(stderr, "work-bench fork:", err)
		return 1
	}
	return 0
}
