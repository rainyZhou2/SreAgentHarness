//go:build incident_failover

package orchestration

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/cpsql/pgdriver"
	"go-sre-harness/internal/work"
	"go-sre-harness/migrations"
)

// TestIncidentPostgresPromotion uses two private Unix sockets, never an ambient DSN.
func TestIncidentPostgresPromotion(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	home, err := os.MkdirTemp("/tmp", "sre-promotion-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(home); err != nil {
			t.Error(err)
		}
	})
	bin, err := exec.CommandContext(ctx, "pg_config", "--bindir").Output()
	if err != nil {
		t.Fatal(err)
	}
	run := func(c context.Context, tool string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(c, filepath.Join(strings.TrimSpace(string(bin)), tool), args...)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "LC_ALL=C"}
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %s: %v", tool, output, err)
		}
	}
	primary, standby := filepath.Join(home, "primary"), filepath.Join(home, "standby")
	run(ctx, "initdb", "-D", primary, "-A", "trust", "-E", "UTF8", "--locale=C", "-U", "postgres")
	start := func(dir string, port int) *pgxpool.Pool {
		t.Helper()
		t.Cleanup(func() {
			if _, err := os.Stat(filepath.Join(dir, "postmaster.pid")); err == nil {
				stop, done := context.WithTimeout(context.Background(), 15*time.Second)
				defer done()
				run(stop, "pg_ctl", "-D", dir, "-m", "fast", "-w", "stop")
			}
		})
		run(ctx, "pg_ctl", "-D", dir, "-w", "-l", dir+".log", "-o", fmt.Sprintf("-c listen_addresses='' -k %s -p %d", home, port), "start")
		pool, err := pgxpool.New(ctx, fmt.Sprintf("postgres://postgres@localhost:%d/postgres?host=%s&sslmode=disable", port, home))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		return pool
	}
	one := start(primary, 55431)
	if err = migrations.Apply(ctx, one); err != nil {
		t.Fatal(err)
	}
	run(ctx, "pg_basebackup", "--checkpoint=fast", "-h", home, "-p", "55431", "-U", "postgres", "-D", standby, "-X", "stream", "-R")
	two := start(standby, 55432)
	p := duty.Policy{Tenant: "t", Subject: "service://prod/search", EscalateTo: "oncall", Levels: []duty.Level{{Name: "incident"}}, AckSeconds: 60, HandoffSeconds: 120, UpdateSeconds: 300, RelayURL: "https://relay.example/status"}
	policies, err := duty.Compile([]duty.Policy{p})
	if err != nil {
		t.Fatal(err)
	}
	cat, err := NewCatalog(nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	service := func(pool *pgxpool.Pool) *Service {
		s := cpsql.OpenPostgres(pgdriver.Wrap(pool))
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		})
		return &Service{Store: s.WithIncidentPolicies(policies), Clock: func() time.Time { return now }, Catalog: cat}
	}
	svc := service(one)
	init := CreateRequest{TenantID: "t", Kind: work.KindIncident, ActorID: "owner", Goal: work.GoalSpec{Intent: "investigate", SubjectRefs: []string{p.Subject}}, IdempotencyKey: "event"}
	w, _, err := svc.Create(ctx, init)
	if err != nil {
		t.Fatal(err)
	}
	send := func(w work.Work, actor string, c duty.Command) work.Work {
		t.Helper()
		c.Generation = 1
		payload, err := json.Marshal(CommandPayload{Incident: &c})
		if err != nil {
			t.Fatal(err)
		}
		result, err := svc.Command(ctx, CommandRequest{Type: work.CmdIncident, WorkID: w.ID, TenantID: "t", ActorID: actor, Approver: actor == "review", ExpectedVersion: w.Version, Payload: payload, IdempotencyKey: c.Operation})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	w = send(w, "alice", duty.Command{Operation: "claim", Role: "commander"})
	w = send(w, "alice", duty.Command{Operation: "draft", Template: "investigating"})
	state, err := svc.Store.IncidentDuty(ctx, "t", w.ID)
	if err != nil {
		t.Fatal(err)
	}
	notice := state.Notice.ID
	w = send(w, "review", duty.Command{Operation: "publish", Ref: notice})
	before := w
	offer := duty.Command{Operation: "offer", Role: "commander", To: "bob"}
	w = send(w, "alice", offer)
	leased, state, err := svc.Store.ApplyDuty(ctx, work.Mutation{TenantID: "t", WorkID: w.ID, ExpectedVersion: w.Version, ActorID: "worker", ActorType: "system", Now: now}, duty.Input{System: true, Claim: "old", Command: duty.Command{Operation: "tick", Generation: 1}})
	if err != nil || state.Notice.Status != "sending" {
		t.Fatal(err, state)
	}
	offerID := state.Roles["commander"].OfferID
	var lsn string
	if err = one.QueryRow(ctx, "SELECT pg_current_wal_flush_lsn()::text").Scan(&lsn); err != nil {
		t.Fatal(err)
	}
	poll := time.NewTicker(25 * time.Millisecond)
	defer poll.Stop()
	for {
		var caught bool
		if err = two.QueryRow(ctx, "SELECT pg_is_in_recovery() AND COALESCE(pg_last_wal_replay_lsn() >= $1::pg_lsn,false)", lsn).Scan(&caught); err != nil {
			t.Fatal(err)
		}
		if caught {
			break
		}
		select {
		case <-poll.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	run(ctx, "pg_ctl", "-D", primary, "-w", "-m", "fast", "stop")
	run(ctx, "pg_ctl", "-D", standby, "-w", "promote")
	svc = service(two)
	if replay := send(before, "alice", offer); replay.Version != w.Version {
		t.Fatal("lost receipt")
	}
	if got, created, err := svc.Create(ctx, init); err != nil || created || got.ID != w.ID {
		t.Fatal("duplicate incident", err)
	}
	accepted := send(leased, "bob", duty.Command{Operation: "accept", Role: "commander", Ref: offerID})
	recorder := &noticeRecorder{calls: []string{notice}}
	worker := DutyWorker{Store: svc.Store, Policies: policies, Sender: recorder, Clock: svc.Clock}
	if err = worker.Tick(ctx); err != nil || len(recorder.calls) != 1 {
		t.Fatal(err, "premature resend")
	}
	now = now.Add(31 * time.Second)
	if err = worker.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	state, err = svc.Store.IncidentDuty(ctx, "t", accepted.ID)
	if err != nil || state.Roles["commander"].Owner != "bob" || state.Notice.Status != "delivered" || len(recorder.calls) != 2 || recorder.calls[1] != notice {
		t.Fatal("lost handoff or changed deduplication key", err, state)
	}
}
