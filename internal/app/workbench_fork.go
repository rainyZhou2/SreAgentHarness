package app

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"go-sre-harness/internal/workbench"
)

func workBenchFork(args []string, out, stderr io.Writer) int {
	fs := flag.NewFlagSet("fork", flag.ContinueOnError)
	fs.SetOutput(stderr)
	digest := fs.String("digest", "", "expected recording digest")
	step := fs.Int64("step", 0, "last committed tool step")
	against := fs.String("against", "", "comparison recording")
	other := fs.String("other-digest", "", "comparison digest")
	html := fs.Bool("html", false, "render local HTML")
	if len(args) == 0 || fs.Parse(args[1:]) != nil || fs.NArg() != 0 || (*against == "") != (*other == "") || *digest == "" || *step <= 0 {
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
		if err == nil {
			if *html {
				err = fork.HTML(out)
			} else {
				err = json.NewEncoder(out).Encode(fork)
			}
		}
	}
	if err != nil {
		fmt.Fprintln(stderr, "work-bench fork:", err)
		return 1
	}
	return 0
}
