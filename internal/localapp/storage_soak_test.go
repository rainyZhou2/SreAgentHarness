//go:build soak

package localapp

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/localstore"
	"go-sre-harness/internal/memory"
	contracts "go-sre-harness/internal/store"
)

func seedHistory(t *testing.T, path string) {
	t.Helper()
	s, err := localstore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, err = s.SQLite().ExecContext(t.Context(), `
 BEGIN;
 CREATE TEMP TABLE seq AS WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<100000) SELECT i,printf('run%06d',i) AS r,'2022-01-01T00:00:00Z' AS d FROM n;
 INSERT INTO objects SELECT 'run',r,'t',0,json_object('id',r,'tenant_id','t','status','FAILED','created_at',d,'updated_at',d,'last_event_seq',1) FROM seq;
 INSERT INTO objects SELECT 'event',r||':00000000000000000001',r,1,json_object('event_id','e'||r,'event_type','failed','tenant_id','t','run_id',r,'event_seq',1,'payload',json_object('reason','historical failure'),'occurred_at',d,'committed_at',d) FROM seq;
 INSERT INTO objects SELECT 'session',r,'t',0,json_object('id',r,'tenant_id','t','status','ACTIVE','created_at',d) FROM seq WHERE i<=10000;
 INSERT INTO objects SELECT 'turn',r,'b',i,json_object('id',r,'session_id',r,'status','FAILED','created_at',d) FROM seq WHERE i<=10000;
 INSERT INTO objects SELECT 'memory',r,'t',0,json_object('mem',json_object('id',r,'tenant_id','t','scope','organization','status','APPROVED','sensitivity','public','title','系统稳定 network '||r,'updated_at',d)) FROM seq WHERE i<=20000;
 UPDATE meta SET value='5' WHERE key='schema_version';
 COMMIT;`)
	if err != nil {
		t.Fatal(err)
	}
}

func TestLocalHistorySoak(t *testing.T) {
	duration := 12 * time.Minute
	if d := os.Getenv("HARNESS_SOAK_DURATION"); d != "" {
		var err error
		duration, err = time.ParseDuration(d)
		if err != nil || duration < time.Second {
			t.Fatal("invalid duration", d)
		}
	}
	ctx := memory.WithAccessContext(t.Context(), memory.AccessContext{TenantID: "t", Subjects: []string{"role:admin"}})
	dir, root := t.TempDir(), t.TempDir()
	path := filepath.Join(dir, "harness.db")
	start := time.Now()
	seedHistory(t, path)
	s, err := localstore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	t.Logf("seeded and migrated 100000 runs, 100000 events, 20000 memories, 10000 sessions and turns each in %v", time.Since(start))
	cursor := ""
	start = time.Now()
	count := 0
	for {
		runs, next, err := s.ListRunsPage(ctx, "t", "", 500, nil, cursor)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range runs {
			if r.ID != fmt.Sprintf("run%06d", 100000-count) {
				t.Fatalf("out of order after %d: %s", count, r.ID)
			}
			count++
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if count != 100000 {
		t.Fatal(count)
	}
	t.Logf("checked %d ordered runs in %v", count, time.Since(start))
	report, err := localstore.ArchiveEvents(ctx, s.SQLite(), time.Now(), 10000, false)
	if err != nil || report.Events != 10000 {
		t.Fatal(report, err)
	}
	t.Logf("archive %+v", report)
	base := filepath.Join(root, "base")
	if _, err := Backup(dir, base); err != nil {
		t.Fatal(err)
	}
	var reads, writes, searches, restores atomic.Int64
	var wg sync.WaitGroup
	work, stop := context.WithTimeout(ctx, duration)
	defer stop()
	launch := func(interval time.Duration, n *atomic.Int64, run func() error) {
		wg.Go(func() {
			tick := time.NewTicker(interval)
			defer tick.Stop()
			for {
				select {
				case <-work.Done():
					return
				case <-tick.C:
					if err := run(); err != nil {
						t.Error(err)
						stop()
						return
					}
					n.Add(1)
				}
			}
		})
	}
	start = time.Now()
	launch(50*time.Millisecond, &writes, func() error {
		r, _, err := s.CreateRun(ctx, domain.CreateRunRequest{TenantID: "t", GoalRef: "new"})
		if err != nil {
			return err
		}
		return s.FailRun(ctx, "t", r.ID, "soak")
	})
	launch(100*time.Millisecond, &reads, func() error {
		events, err := s.ListEvents(ctx, "t", fmt.Sprintf("run%06d", 1+reads.Load()%10000), 0, 1)
		if err != nil || len(events) != 1 {
			return fmt.Errorf("event read %v", err)
		}
		runs, next, err := s.ListRunsPage(ctx, "t", "", 10, nil, "")
		if err != nil || len(runs) != 10 || next == "" {
			return fmt.Errorf("run page %v", err)
		}
		sessions, _, err := s.ListSessionsPage(ctx, "t", contracts.SessionFilter{Limit: 10}, "")
		if err != nil || len(sessions) != 10 || sessions[0].Turns != 1 {
			return fmt.Errorf("session page %v", err)
		}
		return nil
	})
	launch(500*time.Millisecond, &searches, func() error {
		got, err := s.MemoryCandidates(ctx, memory.CandidateQuery{TenantID: "t", Text: "稳定 network", Limit: 10})
		if err != nil || len(got) != 10 || got[0].ID != "run020000" || got[0].FTSRank != 2 {
			return fmt.Errorf("search n=%d err=%v", len(got), err)
		}
		return nil
	})
	verify := func() error {
		d, err := os.MkdirTemp(root, "restore-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(d)
		inc := filepath.Join(d, "delta")
		committed := writes.Load()
		m, err := BackupWithBase(dir, inc, base)
		if err != nil {
			return err
		}
		if m.DeltaFiles != 1 {
			return fmt.Errorf("no database delta: %+v", m)
		}
		dest := filepath.Join(d, "data")
		if _, _, err := RestoreWithBase(dest, inc, base); err != nil {
			return err
		}
		st, err := localstore.Open(filepath.Join(dest, "harness.db"))
		if err != nil {
			return err
		}
		defer st.Close()
		events, err := st.ListEvents(ctx, "t", "run000001", 0, 1)
		if err != nil || len(events) != 1 {
			return fmt.Errorf("restored event %v", err)
		}
		var terminal int64
		if err := st.SQLite().QueryRowContext(ctx, "SELECT count(*) FROM objects WHERE kind='run' AND json_extract(data,'$.status')='FAILED'").Scan(&terminal); err != nil {
			return err
		}
		if terminal < 100000+committed || terminal > 100001+writes.Load() {
			return fmt.Errorf("restore lost writes: %d terminal, %d committed", terminal, committed)
		}
		hits, err := st.MemoryCandidates(ctx, memory.CandidateQuery{TenantID: "t", Text: "run019990", Limit: 1})
		if err != nil || len(hits) != 1 || hits[0].ID != "run019990" {
			return fmt.Errorf("restored memory search %v", err)
		}
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		t.Logf("elapsed=%s writes=%d reads=%d searches=%d saved=%d heapMiB=%d", time.Since(start).Round(time.Second), writes.Load(), reads.Load(), searches.Load(), m.SavedBytes, mem.HeapAlloc>>20)
		return nil
	}
	launch(time.Minute, &restores, verify)
	wg.Wait()
	if err := verify(); err != nil {
		t.Fatal(err)
	}
	if min(reads.Load(), writes.Load(), searches.Load()) == 0 || time.Since(start) < duration {
		t.Fatal("incomplete soak")
	}
	t.Logf("elapsed=%v writes=%d reads=%d searches=%d verified restores=%d", time.Since(start), writes.Load(), reads.Load(), searches.Load(), restores.Load()+1)
}
