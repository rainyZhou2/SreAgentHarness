package orchestration

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
)

type noticeRecorder struct {
	mu    sync.Mutex
	calls []string
}

func (r *noticeRecorder) Send(_ context.Context, url, id, body string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, id)
	if len(r.calls) == 1 {
		return "retry"
	}
	return "delivered"
}

func TestIncidentNoticeRestart(t *testing.T) {
	now := time.Now().UTC()
	db := filepath.Join(t.TempDir(), "duty.db")
	p := duty.Policy{Tenant: "t", Subject: "service://prod/search", EscalateTo: "oncall", Levels: []duty.Level{{Name: "minor"}}, AckSeconds: 5, HandoffSeconds: 15, UpdateSeconds: 60, RelayURL: "https://relay.example/notify"}
	policies, err := duty.Compile([]duty.Policy{p})
	if err != nil {
		t.Fatal(err)
	}
	open := func() *cpsql.Store {
		s, err := cpsql.OpenSQLite(db)
		if err != nil {
			t.Fatal(err)
		}
		s.IncidentPolicies = policies
		return s
	}
	s := open()
	cat, _ := NewCatalog(nil)
	svc := &Service{Store: s, Catalog: cat, Clock: func() time.Time { return now }}
	ctx := t.Context()
	w, _, err := svc.Create(ctx, CreateRequest{TenantID: "t", Kind: work.KindIncident, Goal: work.GoalSpec{Intent: "investigate", SubjectRefs: []string{p.Subject, "deployment://prod/search"}}, ActorID: "bot", IdempotencyKey: "new"})
	if err != nil {
		t.Fatal(err)
	}
	recorder := &noticeRecorder{}
	worker := DutyWorker{Store: s, Policies: policies, Clock: svc.Clock, Sender: recorder}
	now = now.Add(6 * time.Second)
	if err = worker.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	state, err := s.IncidentDuty(ctx, "t", w.ID)
	if err != nil || state == nil || len(state.Escalations) != 1 {
		t.Fatalf("missing escalation %+v %v", state, err)
	}
	w, err = s.GetWork(ctx, "t", w.ID)
	if err != nil {
		t.Fatal(err)
	}
	step := func(actor string, c duty.Command) {
		t.Helper()
		c.Generation = 1
		w, state, err = s.ApplyDuty(ctx, work.Mutation{TenantID: "t", WorkID: w.ID, ActorID: actor, ActorType: "user", Now: now, ExpectedVersion: w.Version, Command: &work.CommandRecord{Type: "incident", Key: c.Operation, RequestHash: c.Operation}}, duty.Input{Command: c, Approver: actor == "bob"})
		if err != nil {
			t.Fatal(err)
		}
	}
	step("alice", duty.Command{Operation: "claim", Role: "commander"})
	step("alice", duty.Command{Operation: "draft", Template: "investigating"})
	step("bob", duty.Command{Operation: "publish", Ref: state.Notice.ID})
	id := state.Notice.ID
	if err = worker.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	defer s.Close()
	worker.Store = s
	if err = worker.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if len(recorder.calls) != 1 {
		t.Fatal("retry before deadline")
	}
	now = now.Add(10 * time.Second)
	var group sync.WaitGroup
	for i := 0; i < 3; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			if err := worker.Tick(ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	group.Wait()
	state, err = s.IncidentDuty(ctx, "t", w.ID)
	if err != nil || state.Notice.Status != "delivered" || len(recorder.calls) != 2 || recorder.calls[0] != id || recorder.calls[1] != id {
		t.Fatal(state, recorder.calls, err)
	}
}

func TestIncidentUnreportedSymptom(t *testing.T) {
	catalog, err := NewCatalog(nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	in := Ingestor{Catalog: catalog, Clock: func() time.Time { return now }}
	e := eventing.Envelope{ID: "a", Source: "gateway", Type: "alert.firing", TenantID: "t", SubjectRef: "service://prod/a"}
	if err := e.Normalize(now); err != nil {
		t.Fatal(err)
	}
	n, err := in.newWork(eventing.Rule{Template: "incident"}, eventing.Record{Envelope: e, ReceivedAt: now})
	if err != nil || !n.Signal.OccurredAt.IsZero() || !n.Signal.ReceivedAt.Equal(now) {
		t.Fatal(err, n.Signal)
	}
}
