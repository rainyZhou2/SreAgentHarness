package orchestration

import (
	"path/filepath"
	"strings"
	"testing"

	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/store/cpsql"
)

func TestBacklogScrapeFailureDoesNotPublishFalseZeroes(t *testing.T) {
	store, err := cpsql.OpenSQLite(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	reg := obs.NewRegistry()
	registerBacklog(reg, store)
	var ok, failed strings.Builder
	reg.Write(t.Context(), &ok)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reg.Write(t.Context(), &failed)
	const zero = `harness_event_inbox_backlog{state="NEW"} 0`
	if !strings.Contains(ok.String(), "harness_backlog_scrape_success 1") || !strings.Contains(ok.String(), zero) {
		t.Fatal("expected measured empty inbox")
	}
	if !strings.Contains(failed.String(), "harness_backlog_scrape_success 0") || strings.Contains(failed.String(), zero) {
		t.Fatal("missing data must be distinguishable from an empty inbox")
	}
}
