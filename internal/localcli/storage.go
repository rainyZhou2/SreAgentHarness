package localcli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/localapp"
	"go-sre-harness/internal/localstore"
)

func Storage(ctx context.Context, cmd string, args []string, defaultDir string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	data := fs.String("data", defaultDir, "local data directory")
	switch cmd {
	case "archive":
		age := fs.String("older-than", "90d", "compress events from terminal runs older than this duration")
		limit := fs.Int("limit", 1000, "maximum events in this transaction")
		apply := fs.Bool("yes", false, "apply changes")
		if fs.Parse(args) != nil || fs.NArg() != 0 {
			return 2
		}
		if *limit < 1 || *limit > localstore.MaxArchiveEvents {
			fmt.Fprintf(stderr, "limit must be 1..%d\n", localstore.MaxArchiveEvents)
			return 2
		}
		d, err := parseAge(*age)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		report, err := localapp.Archive(ctx, *data, d, *limit, !*apply)
		if err != nil {
			fmt.Fprintln(stderr, "harness local archive:", err)
			return 1
		}
		verb := "archived"
		if report.DryRun {
			verb = "would archive"
		}
		fmt.Fprintf(stdout, "%s %d events in %d blocks (%s to approximately %s of payload)\n", verb, report.Events, report.Blocks, localapp.FormatBytes(report.OriginalBytes), localapp.FormatBytes(report.StoredBytes))
		return 0
	case "merge":
		return Merge(ctx, args, *data, stdout, stderr)
	case "backup":
		base := fs.String("base", "", "standalone backup for unchanged files and blocks")
		out := fs.String("out", "", "archive path (default: ./harness-backup-<time>.tar.gz)")
		if fs.Parse(args) != nil || fs.NArg() != 0 {
			return 2
		}
		if *out == "" {
			*out = "harness-backup-" + time.Now().UTC().Format("20060102T150405Z") + ".tar.gz"
		}
		m, err := localapp.BackupWithBase(*data, *out, *base)
		if err != nil {
			fmt.Fprintln(stderr, "harness local backup:", err)
			return 1
		}
		fmt.Fprintf(stdout, "backup written: %s (%d files, %s logical, %d reused files, %d block deltas, %s omitted block data)\n", *out, m.Files, localapp.FormatBytes(m.Bytes), m.Reused, m.DeltaFiles, localapp.FormatBytes(m.SavedBytes))
		return 0
	case "restore":
		base := fs.String("base", "", "full backup required by an incremental archive")
		if fs.Parse(args) != nil || fs.NArg() != 1 {
			fmt.Fprintln(stderr, "usage: harness local restore [-data DIR] [-base FULL] FILE")
			return 2
		}
		prev, m, err := localapp.RestoreWithBase(*data, fs.Arg(0), *base)
		if err != nil {
			fmt.Fprintln(stderr, "harness local restore:", err)
			return 1
		}
		fmt.Fprintf(stdout, "restored %s (made %s)\n", *data, m.CreatedAt.Format(time.RFC3339))
		if prev != "" {
			fmt.Fprintf(stdout, "previous data kept at %s (delete it when you no longer need it)\n", prev)
		}
		return 0
	case "prune":
		age := fs.String("older-than", "30d", "delete replay-only artifacts older than this (e.g. 30d, 72h)")
		yes := fs.Bool("yes", false, "apply; without it only report what would be deleted")
		if fs.Parse(args) != nil || fs.NArg() != 0 {
			return 2
		}
		d, err := parseAge(*age)
		if err != nil {
			fmt.Fprintln(stderr, "harness local prune:", err)
			return 2
		}
		r, err := localapp.Prune(*data, d, !*yes)
		if err != nil {
			fmt.Fprintln(stderr, "harness local prune:", err)
			return 1
		}
		verb := "deleted"
		if r.DryRun {
			verb = "would delete"
		}
		fmt.Fprintf(stdout, "%s %d files (%s): model prompts, raw responses and manifests older than %s. Results, steps, tool output, memories and event logs are kept.\n",
			verb, r.Files, localapp.FormatBytes(r.Bytes), *age)
		if r.DryRun && r.Files > 0 {
			fmt.Fprintln(stdout, "re-run with -yes to apply")
		}
		return 0
	}
	fmt.Fprintln(stderr, "expected backup, restore, merge, archive or prune")
	return 2
}

// parseAge accepts Go durations and a "d" (days) suffix.
func parseAge(s string) (time.Duration, error) {
	if n, ok := strings.CutSuffix(s, "d"); ok {
		days, err := strconv.Atoi(n)
		if err != nil || days <= 0 || days > int(math.MaxInt64/(24*time.Hour)) {
			return 0, fmt.Errorf("invalid age %q", s)
		}
		return time.Duration(days) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("invalid age %q (use 30d or 72h)", s)
	}
	return d, nil
}
