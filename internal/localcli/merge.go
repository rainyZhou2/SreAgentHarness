package localcli

import (
	"context"
	"flag"
	"fmt"
	"io"

	"go-sre-harness/internal/localapp"
)

func Merge(ctx context.Context, args []string, defaultDir string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("merge", flag.ContinueOnError)
	fs.SetOutput(stderr)
	data := fs.String("data", defaultDir, "source data directory")

	out := fs.String("out", "", "new data directory for the merged database")
	if fs.Parse(args) != nil || fs.NArg() != 0 || *out == "" {
		fmt.Fprintln(stderr, "usage: merge [-data DIR] -out NEW_DIR")
		return 2
	}
	if err := localapp.Merge(ctx, *data, *out); err != nil {
		fmt.Fprintln(stderr, "harness local merge:", err)
		return 1
	}
	fmt.Fprintf(stdout, "merged into %s (source unchanged, credentials excluded). Unset HARNESS_LOCAL_DB and HARNESS_CONTROLPLANE_DB before using the new directory.\n", *out)
	return 0
}
