package workapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/experience"
	"go-sre-harness/internal/governance"
	"go-sre-harness/internal/impact"
	"go-sre-harness/internal/observability"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/postmortem"
	"go-sre-harness/internal/protocol"
	"go-sre-harness/internal/runbook"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/pg"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workapi"
	"go-sre-harness/internal/world"
	"go-sre-harness/pkg/workclient"
	_ "go-sre-harness/plugins/observability"
)

type testAudit struct {
	mu      sync.Mutex
	entries []pg.AuditEntry
}

func (a *testAudit) Audit(_ context.Context, entry pg.AuditEntry) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.entries = append(a.entries, entry)
	return nil
}

func (a *testAudit) snapshot() []pg.AuditEntry {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]pg.AuditEntry(nil), a.entries...)
}

type testenv struct {
	t     *testing.T
	srv   *httptest.Server
	store *cpsql.Store
	api   *workapi.API
	audit *testAudit
}

func newTest(t *testing.T) *testenv {
	s, err := cpsql.OpenSQLite(filepath.Join(t.TempDir(), "cp.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	cat, err := orchestration.NewCatalog(nil)
	if err != nil {
		t.Fatal(err)
	}
	router, _ := eventing.NewRouter(nil)
	ws := &world.Service{Store: s}
	limits := orchestration.DefaultQueueLimits()
	bl := limits[work.QueueBatch]
	bl.MaxBacklog = 2
	limits[work.QueueBatch] = bl
	audit := &testAudit{}
	a := &workapi.API{Store: s, Service: &orchestration.Service{Store: s, Catalog: cat, Log: quiet, Queues: limits},
		Ingestor: &orchestration.Ingestor{Store: s, Router: router, Catalog: cat, Log: quiet}, Audit: audit,
		World: ws, Log: quiet, Postmortems: &postmortem.Builder{Ledger: s}, StreamPoll: 10 * time.Millisecond,
		Broker: &observability.Broker{Catalog: s, Audit: s, Endpoints: map[string]observability.Endpoint{"prom-prod": {URL: "http://127.0.0.1:1"}},
			Credentials: observability.Credentials{}, Local: map[string]observability.Factory{"ledger": impact.Ledger(s)}},
		Attestation: func() governance.Attestation {
			return governance.Evaluate(governance.Input{Tier: governance.TierLocal, Flags: governance.Flags{Engine: true}})
		}}
	mux := http.NewServeMux()
	a.Register(mux)
	roles := a.RouteRoles()
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := auth.Principal{Tenant: r.Header.Get("X-Tenant"), Subject: r.Header.Get("X-User"), Method: "token"}
		for _, x := range strings.Split(r.Header.Get("X-Roles"), ",") {
			p.Roles = append(p.Roles, auth.Role(x))
		}
		if scope := r.Header.Get("X-Scope"); scope != "" {
			p.Scope = &auth.Scope{Resources: []string{scope}}
		}
		_, pattern := mux.Handler(r)
		if need, ok := roles[pattern]; ok && !p.Has(need) {
			http.Error(w, `{"error":"forbidden","message":"missing role"}`, http.StatusForbidden)
			return
		}
		mux.ServeHTTP(w, r.WithContext(auth.WithPrincipal(r.Context(), p)))
	})
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &testenv{t: t, srv: srv, store: s, api: a, audit: audit}
}

func (e *testenv) client(tenant, roles string) *workclient.Client {
	c := workclient.New(e.srv.URL, "")
	c.Header = http.Header{"X-Tenant": {tenant}, "X-User": {"u-" + roles}, "X-Roles": {roles}}
	return c
}

func status(err error) int {
	var apiErr *workclient.Error
	if errors.As(err, &apiErr) {
		return apiErr.Status
	}
	return 0
}

var goal = workclient.Goal{Intent: "restore search latency", SubjectRefs: []string{"service://prod/search-api"}}

// Every current route has a role; none is reachable without one.
func TestCurrentRoutesHaveRoles(t *testing.T) {
	e := newTest(t)
	roles := e.api.RouteRoles()
	for _, route := range []string{"GET /api/work-graphs/{id}", "POST /api/works/{id}/children", "POST /api/works/{id}/caused-by", "GET /api/observability/sources",
		"POST /api/observability/sources", "POST /api/observability/sources/{id}/probe", "POST /api/observability/query",
		"GET /api/observability/evidence/{id}", "POST /api/work-templates/{id}/dry-run", "GET /api/governance/attestation", "GET /api/quotas"} {
		if _, ok := roles[route]; !ok {
			t.Errorf("route %s has no role", route)
		}
	}
	if roles["POST /api/observability/sources"] != auth.Admin || roles["POST /api/actions/{id}/break-glass/review"] != auth.Approver {
		t.Fatal("source changes need admin, break-glass reviews an approver")
	}
}

func TestCurrentGraphViewAndSDK(t *testing.T) {
	e := newTest(t)
	ctx := context.Background()
	op, viewer, other := e.client("t1", "operator"), e.client("t1", "viewer"), e.client("t2", "operator")
	parent, err := op.Works().Create(ctx, "incident-1", workclient.CreateWork{Kind: "incident", Title: "search p99", Goal: goal})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := viewer.CreateChild(ctx, parent.ID, "c0", workclient.CreateChild{}); status(err) != http.StatusForbidden {
		t.Fatalf("a viewer cannot create children: %v", err)
	}
	rca, err := op.CreateChild(ctx, parent.ID, "c1", workclient.CreateChild{Title: "RCA", Goal: workclient.Goal{Intent: "find the root cause"}})
	if err != nil || rca.ParentID != parent.ID || len(rca.Goal.SubjectRefs) != 1 {
		t.Fatalf("child: %+v %v", rca, err)
	}
	again, err := op.CreateChild(ctx, parent.ID, "c1", workclient.CreateChild{Title: "RCA", Goal: workclient.Goal{Intent: "find the root cause"}})
	if err != nil || again.ID != rca.ID {
		t.Fatalf("child creation must be idempotent: %v", err)
	}
	if _, err := op.CreateChild(ctx, parent.ID, "c2", workclient.CreateChild{Goal: workclient.Goal{Intent: "x",
		SubjectRefs: []string{"service://prod/billing"}}}); status(err) != http.StatusBadRequest {
		t.Fatalf("a child outside the parent's subjects: %v", err)
	}
	if _, err := other.CreateChild(ctx, parent.ID, "c3", workclient.CreateChild{}); status(err) != http.StatusNotFound {
		t.Fatalf("another tenant must not see the parent: %v", err)
	}
	review, err := op.CreateChild(ctx, parent.ID, "c4", workclient.CreateChild{Title: "Review", Goal: workclient.Goal{Intent: "review"},
		DependsOn: []orchestration.ChildDependency{{WorkID: rca.ID}}})
	if err != nil || review.WakeAt != nil {
		t.Fatalf("a dependent child must be held: %+v %v", review.WakeAt, err)
	}
	g, err := viewer.Graph(ctx, review.ID)
	if err != nil || g.RootID != parent.ID || len(g.Nodes) != 3 || len(g.Edges) != 1 {
		t.Fatalf("graph: %+v %v", g, err)
	}
	if _, err := other.Graph(ctx, parent.ID); status(err) != http.StatusNotFound {
		t.Fatalf("graph across tenants: %v", err)
	}
	v, err := viewer.View(ctx, review.ID)
	if err != nil || v.SchemaVersion != protocol.SchemaVersion || v.ContractVersion != protocol.ContractVersion || v.MinimumReaderVersion != protocol.MinimumReaderVersion || v.WaitingOn != "another Work" || len(v.Stages) == 0 || len(v.Controls) == 0 {
		t.Fatalf("view: %+v %v", v, err)
	}
	pv, _ := viewer.View(ctx, parent.ID)
	if len(pv.Children) != 2 {
		t.Fatalf("parent view children: %d", len(pv.Children))
	}
}

// §13.2: a client that reconnects with the last sequence it saw gets every
// persisted event exactly once, in order, in the stable contract.
func TestSubscribeResumesWithoutGapsOrDuplicates(t *testing.T) {
	e := newTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	op := e.client("t1", "operator,approver")
	w, err := op.Works().Create(ctx, "sub-1", workclient.CreateWork{Kind: "incident", Title: "x", Goal: goal})
	if err != nil {
		t.Fatal(err)
	}
	note := func(n int) {
		for i := 0; i < n; i++ {
			if err := e.store.NoteWork(ctx, "t1", w.ID, "work.related_event", "system", "test", map[string]any{"i": i}); err != nil {
				t.Fatal(err)
			}
		}
	}
	note(5)
	first, cancelFirst := context.WithCancel(ctx)
	events, _ := op.Works().Subscribe(first, w.ID, 0)
	var seen []int64
	for ev := range events {
		if ev.SchemaVersion != protocol.SchemaVersion || ev.ContractVersion != protocol.ContractVersion || ev.MinimumReaderVersion != protocol.MinimumReaderVersion || ev.TenantID != "t1" || ev.WorkID != w.ID {
			t.Fatalf("event: %+v", ev)
		}
		seen = append(seen, ev.Sequence)
		if len(seen) == 4 {
			cancelFirst() // the connection drops mid-stream
			break
		}
	}
	cancelFirst()
	note(3)
	if _, err := op.Command(ctx, w.ID, "cancel-1", work.CmdCancel, nil, "done", 0); err != nil {
		t.Fatal(err)
	}
	events, errs := op.Works().Subscribe(ctx, w.ID, seen[len(seen)-1])
	var last workclient.Event
	for ev := range events {
		seen = append(seen, ev.Sequence)
		last = ev
	}
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	for i, s := range seen {
		if s != int64(i+1) {
			t.Fatalf("sequence must be gap-free and without duplicates: %v", seen)
		}
	}
	snapshot, err := op.View(ctx, w.ID)
	if err != nil || last.Sequence != snapshot.LastSeq {
		t.Fatalf("the stream must drain the terminal transaction: last=%d durable=%d error=%v", last.Sequence, snapshot.LastSeq, err)
	}
	page, err := op.ContractEvents(ctx, w.ID, 0, 3)
	if err != nil || len(page) != 3 || page[0].Type != protocol.WorkCreated {
		t.Fatalf("contract page: %+v %v", page, err)
	}
	// Clients that ask for nothing keep the previous shape.
	old, err := op.Events(ctx, w.ID, 0, 1)
	if err != nil || len(old) != 1 || old[0].Type != "work.created" || old[0].Seq != 1 {
		t.Fatalf("legacy events changed: %+v %v", old, err)
	}
}

func TestCurrentSourcesQuotasIntentsDryRunRunbooks(t *testing.T) {
	e := newTest(t)
	ctx := context.Background()
	admin, op, viewer := e.client("t1", "admin"), e.client("t1", "operator"), e.client("t1", "viewer")
	src := workclient.Source{ID: "prom", Kind: observability.SignalMetrics, Backend: "prometheus", Environment: "prod",
		EndpointRef: "prom-prod", AllowedScope: []string{"service://prod"}, State: observability.StateActive,
		Queries: map[string]string{"error_rate": `rate(errors{service="${service}"}[5m])`}}
	if _, err := op.PutSource(ctx, src, 0, ""); status(err) != http.StatusForbidden {
		t.Fatalf("only admins register sources: %v", err)
	}
	bad := src
	bad.EndpointRef = "http-evil"
	if _, err := admin.PutSource(ctx, bad, 0, ""); status(err) != http.StatusBadRequest {
		t.Fatalf("an endpoint the server does not know: %v", err)
	}
	stored, err := admin.PutSource(ctx, src, 0, "first")
	if err != nil || stored.Version != 1 || stored.TenantID != "t1" || !stored.QueryCaps.ReadOnly {
		t.Fatalf("put source: %+v %v", stored, err)
	}
	if _, err := admin.PutSource(ctx, src, 7, ""); status(err) != http.StatusPreconditionFailed {
		t.Fatalf("stale If-Match: %v", err)
	}
	if list, err := e.client("t2", "viewer").Sources(ctx); err != nil || len(list) != 0 {
		t.Fatalf("another tenant sees the source: %v %v", list, err)
	}
	// The endpoint is closed: the probe reports it, the source degrades, and
	// neither the result nor the health carries the address.
	h, err := op.ProbeSource(ctx, "prom")
	if err != nil || h.OK || strings.Contains(h.Error, "127.0.0.1") {
		t.Fatalf("probe: %+v %v", h, err)
	}
	res, _, err := op.Observe(ctx, "", workclient.Query{SourceID: "prom", SubjectRef: "service://prod/search-api", QueryRef: "error_rate"})
	if err != nil || res.Status != observability.StatusUnavailable || res.Healthy() {
		t.Fatalf("query against a dead source: %+v %v", res, err)
	}
	res, _, _ = op.Observe(ctx, "", workclient.Query{SourceID: "prom", SubjectRef: "service://prod/x", Expression: "up"})
	if res.Status != observability.StatusDenied {
		t.Fatalf("an operator cannot send raw expressions: %s", res.Status)
	}

	att, err := viewer.Attestation(ctx)
	if err != nil || att.Stage != governance.G2 || att.Tier != "local" {
		t.Fatalf("attestation: %+v %v", att, err)
	}
	if _, err := viewer.Quotas(ctx); err != nil {
		t.Fatal(err)
	}
	in, err := viewer.RouteIntent(ctx, "排查 Redis 超时")
	if err != nil || !in.NeedsWork || in.Kind != work.KindIncident || in.Writes != work.WritesForbidden {
		t.Fatalf("intent: %+v %v", in, err)
	}
	plan, err := op.DryRun(ctx, "incident", goal)
	if err != nil || len(plan.Steps) == 0 || !plan.OK || !strings.Contains(plan.Closes, "human confirmation") {
		t.Fatalf("dry run: %+v %v", plan, err)
	}
	plan, err = op.DryRun(ctx, work.TemplateFollowUp, goal)
	if err != nil || plan.OK || !strings.Contains(strings.Join(plan.Problems, " "), "action runtime is off") {
		t.Fatalf("a template with an action stage while the runtime is off must name the problem: %+v %v", plan.Problems, err)
	}
	if ws, _ := op.ListWorks(ctx, workclient.ListFilter{}); len(ws) != 0 {
		t.Fatalf("a dry run created %d Work(s)", len(ws))
	}

	// Load shedding: the batch queue refuses new Works past its backlog;
	// an incident is always admitted.
	for i := 0; i < 2; i++ {
		if _, err := op.Works().Create(ctx, "batch-"+cpkit.NewID(), workclient.CreateWork{Kind: "routine", Title: "eval", Goal: goal,
			Queue: work.QueueBatch}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := op.Works().Create(ctx, "batch-over", workclient.CreateWork{Kind: "routine", Title: "eval", Goal: goal,
		Queue: work.QueueBatch}); status(err) != http.StatusTooManyRequests {
		t.Fatalf("the batch queue must shed: %v", err)
	}
	if _, err := op.Works().Create(ctx, "inc-over", workclient.CreateWork{Kind: "incident", Title: "p99", Goal: goal}); err != nil {
		t.Fatalf("an incident is never shed: %v", err)
	}

	if _, err := e.store.PutRunbook(ctx, "t1", runbook.Spec{ID: "incident.search-latency", Version: 3, Owner: "team-search",
		Safety: runbook.Safety{HumanApproval: true, RehearsalRequired: true}, Lifecycle: runbook.Lifecycle{TemplateID: "incident"}},
		runbook.Active, 0); err != nil {
		t.Fatal(err)
	}
	rb, err := e.store.GetRunbook(ctx, "t1", "incident.search-latency", 0)
	if err != nil || len(rb.Problems("", time.Now())) != 1 {
		t.Fatalf("an unrehearsed runbook reports it: %+v %v", rb.Problems("", time.Now()), err)
	}
}

func TestIncidentViewExposesOrthogonalProjection(t *testing.T) {
	e := newTest(t)
	ctx := context.Background()
	client := e.client("t1", "operator")
	incidentWork, err := client.CreateWork(ctx, "incident-projection", workclient.CreateWork{Kind: "incident", Goal: goal})
	if err != nil {
		t.Fatal(err)
	}
	view, err := client.View(ctx, incidentWork.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Incident == nil || view.Incident.WorkID != incidentWork.ID || view.Incident.Generation != incidentWork.Generation ||
		view.Incident.Recovery.Status != "IMPACT_ACTIVE" || view.Incident.RCA.Status != "NOT_STARTED" ||
		view.Incident.Postmortem.Status != "NOT_STARTED" || view.Incident.Children == nil ||
		view.Incident.CausedBy != nil || view.Incident.SecondaryIncidents == nil {
		t.Fatalf("incident projection: %+v", view.Incident)
	}

	routine, err := client.CreateWork(ctx, "routine-view", workclient.CreateWork{Kind: "routine", Goal: goal})
	if err != nil {
		t.Fatal(err)
	}
	routineView, err := client.View(ctx, routine.ID)
	if err != nil || routineView.Incident != nil {
		t.Fatalf("non-incident gained projection: %+v %v", routineView.Incident, err)
	}
}

func createTestSecondaryAction(t *testing.T, e *testenv, w work.Work, dispatched bool) action.Record {
	t.Helper()
	now := time.Date(2026, 11, 14, 12, 0, 0, 0, time.UTC)
	p := action.Plan{ID: cpkit.NewID(), TenantID: w.TenantID, WorkID: w.ID, Generation: w.Generation,
		ActionName: "deployment.rollback", ActionVersion: "1", Risk: domain.RiskR1, TargetRef: goal.SubjectRefs[0],
		Args: json.RawMessage(`{"request":"` + cpkit.NewID() + `"}`), CreatedAt: now, ExpiresAt: now.Add(time.Hour)}
	p.Seal()
	r := action.Record{Plan: p, State: action.StateReady, UpdatedAt: now}
	if dispatched {
		r.State, r.MayHaveDispatched, r.DispatchedAt = action.StateDispatched, true, &now
	}
	stored, _, err := e.store.CreateAction(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	return stored
}

func createTestSecondarySource(t *testing.T, e *testenv, client *workclient.Client) (work.Work, work.Work) {
	t.Helper()
	source, err := client.CreateWork(context.Background(), "secondary-source-"+cpkit.NewID(), workclient.CreateWork{Kind: "incident", Goal: goal})
	if err != nil {
		t.Fatal(err)
	}
	mitigation, err := client.CreateChild(context.Background(), source.ID, "secondary-mitigation-"+cpkit.NewID(), workclient.CreateChild{
		Goal: workclient.Goal{Intent: "mitigate", SubjectRefs: goal.SubjectRefs, Labels: map[string]string{"child_key": "mitigation"}}})
	if err != nil {
		t.Fatal(err)
	}
	return source, mitigation
}

func TestWorkActionsIncludeScopedApprovalCards(t *testing.T) {
	e := newTest(t)
	_, wk := createTestSecondarySource(t, e, e.client("t1", "operator"))
	first := createTestSecondaryAction(t, e, wk, true)
	second := createTestSecondaryAction(t, e, wk, false)
	get := func(path, scope string, want int) map[string]json.RawMessage {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, e.srv.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header = e.client("t1", "viewer").Header
		req.Header.Set("X-Scope", scope)
		resp, err := e.srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body map[string]json.RawMessage
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || resp.StatusCode != want {
			t.Fatalf("GET %s: status %d, error %v", path, resp.StatusCode, err)
		}
		return body
	}
	path := "/api/works/" + wk.ID + "/actions"
	if get(path, "", http.StatusOK)["approval_cards"] != nil {
		t.Fatal("default action list changed")
	}
	path += "?include=approval_cards"
	if get(path, "service://other/*", http.StatusForbidden)["approval_cards"] != nil {
		t.Fatal("exposed out-of-scope cards")
	}
	var cards map[string]json.RawMessage
	if err := json.Unmarshal(get(path, "", http.StatusOK)["approval_cards"], &cards); err != nil || len(cards) != 2 {
		t.Fatalf("cards: %v %v", cards, err)
	}
	for _, rec := range []action.Record{first, second} {
		want := get("/api/actions/"+rec.ID+"/approval-card", "", http.StatusOK)
		var got map[string]json.RawMessage
		if err := json.Unmarshal(cards[rec.ID], &got); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("approval context differs for %s: %v", rec.ID, err)
		}
	}
}

func TestSecondaryIncidentAPIProjectsExplicitCause(t *testing.T) {
	e := newTest(t)
	ctx := context.Background()
	client := e.client("t1", "operator")
	source, mitigation := createTestSecondarySource(t, e, client)
	act := createTestSecondaryAction(t, e, mitigation, true)
	secondary, err := client.CreateWork(ctx, "secondary-incident", workclient.CreateWork{Kind: "incident", Goal: goal,
		CausedBy: &workclient.CreateCause{IncidentID: source.ID, ActionID: act.ID}})
	if err != nil {
		t.Fatal(err)
	}
	sourceView, err := client.View(ctx, source.ID)
	if err != nil || sourceView.Incident == nil || len(sourceView.Incident.SecondaryIncidents) != 1 {
		t.Fatalf("source view=%+v err=%v", sourceView.Incident, err)
	}
	item := sourceView.Incident.SecondaryIncidents[0]
	if item.WorkID != secondary.ID || item.ActionID != act.ID || item.MitigationWorkID != mitigation.ID || item.Relation != "mitigation_caused" {
		t.Fatalf("secondary item=%+v", item)
	}
	secondaryView, err := client.View(ctx, secondary.ID)
	if err != nil || secondaryView.Incident == nil || secondaryView.Incident.CausedBy == nil ||
		secondaryView.Incident.CausedBy.IncidentID != source.ID || secondaryView.Incident.CausedBy.ActionID != act.ID {
		t.Fatalf("secondary view=%+v err=%v", secondaryView.Incident, err)
	}
}

func TestSecondaryIncidentAPIRejectsUndispatchedAction(t *testing.T) {
	e := newTest(t)
	ctx := context.Background()
	client := e.client("t1", "operator")
	source, mitigation := createTestSecondarySource(t, e, client)
	act := createTestSecondaryAction(t, e, mitigation, false)
	_, err := client.CreateWork(ctx, "secondary-undispatched", workclient.CreateWork{Kind: "incident", Goal: goal,
		CausedBy: &workclient.CreateCause{IncidentID: source.ID, ActionID: act.ID}})
	if status(err) != http.StatusBadRequest {
		t.Fatalf("undispatched action accepted: %v", err)
	}
	if _, err := e.store.WorkByIdempotencyKey(ctx, "t1", "secondary-undispatched"); !errors.Is(err, work.ErrNotFound) {
		t.Fatalf("rejected API request created a Work: %v", err)
	}
}

func postCauseBackfill(t *testing.T, e *testenv, tenant, roles, workID, key, version string, body workclient.LinkCauseRequest) (int, string, http.Header) {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, e.srv.URL+"/api/works/"+workID+"/caused-by", strings.NewReader(string(data)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant", tenant)
	req.Header.Set("X-User", "u-"+roles)
	req.Header.Set("X-Roles", roles)
	req.Header.Set("Idempotency-Key", key)
	if version != "" {
		req.Header.Set("If-Match", version)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out struct {
		Code string `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	return resp.StatusCode, out.Code, resp.Header
}

func TestIncidentCauseBackfillAPIProjectsAndAudits(t *testing.T) {
	e := newTest(t)
	ctx := context.Background()
	client := e.client("t1", "operator")
	source, mitigation := createTestSecondarySource(t, e, client)
	act := createTestSecondaryAction(t, e, mitigation, true)
	target, err := client.CreateWork(ctx, "backfill-target", workclient.CreateWork{Kind: "incident", Goal: goal})
	if err != nil {
		t.Fatal(err)
	}
	req := workclient.LinkCauseRequest{IncidentID: source.ID, ActionID: act.ID, Reason: "verified in postmortem"}
	updated, err := client.LinkIncidentCause(ctx, target.ID, "api-backfill", target.Version, req)
	if err != nil || updated.Version != target.Version+1 {
		t.Fatalf("backfill=%+v err=%v", updated, err)
	}
	replay, err := client.LinkIncidentCause(ctx, target.ID, "api-backfill", target.Version, req)
	if err != nil || replay.Version != updated.Version || replay.LastSeq != updated.LastSeq {
		t.Fatalf("replay=%+v err=%v first=%+v", replay, err, updated)
	}
	noOp, err := client.LinkIncidentCause(ctx, target.ID, "api-backfill-noop", updated.Version, req)
	if err != nil || noOp.Version != updated.Version || noOp.LastSeq != updated.LastSeq {
		t.Fatalf("no-op=%+v err=%v", noOp, err)
	}
	targetView, err := client.View(ctx, target.ID)
	if err != nil || targetView.Incident == nil || targetView.Incident.CausedBy == nil ||
		targetView.Incident.CausedBy.IncidentID != source.ID || targetView.Incident.CausedBy.ActionID != act.ID {
		t.Fatalf("target view=%+v err=%v", targetView.Incident, err)
	}
	sourceView, err := client.View(ctx, source.ID)
	if err != nil || sourceView.Incident == nil || len(sourceView.Incident.SecondaryIncidents) != 1 ||
		sourceView.Incident.SecondaryIncidents[0].WorkID != target.ID {
		t.Fatalf("source view=%+v err=%v", sourceView.Incident, err)
	}
	var outcomes []string
	for _, entry := range e.audit.snapshot() {
		if entry.Action != "work.incident_cause.link" {
			continue
		}
		outcomes = append(outcomes, entry.Outcome)
		if entry.ResourceID != target.ID || entry.Details["incident_id"] != source.ID || entry.Details["action_id"] != act.ID {
			t.Fatalf("audit entry=%+v", entry)
		}
	}
	if len(outcomes) != 3 || outcomes[0] != "applied" || outcomes[1] != "unchanged" || outcomes[2] != "unchanged" {
		t.Fatalf("audit outcomes=%v", outcomes)
	}
}

func TestIncidentCauseBackfillAPIValidationAndScope(t *testing.T) {
	e := newTest(t)
	ctx := context.Background()
	client, viewer, other := e.client("t1", "operator"), e.client("t1", "viewer"), e.client("t2", "operator")
	source, mitigation := createTestSecondarySource(t, e, client)
	act := createTestSecondaryAction(t, e, mitigation, true)
	target, err := client.CreateWork(ctx, "backfill-validation", workclient.CreateWork{Kind: "incident", Goal: goal})
	if err != nil {
		t.Fatal(err)
	}
	req := workclient.LinkCauseRequest{IncidentID: source.ID, ActionID: act.ID, Reason: "confirmed"}
	if _, err := viewer.LinkIncidentCause(ctx, target.ID, "viewer", target.Version, req); status(err) != http.StatusForbidden {
		t.Fatalf("viewer error=%v", err)
	}
	if code, apiCode, _ := postCauseBackfill(t, e, "t1", "operator", target.ID, "missing-version", "", req); code != http.StatusPreconditionRequired || apiCode != "if_match_required" {
		t.Fatalf("missing If-Match: code=%d api=%s", code, apiCode)
	}
	if code, _, _ := postCauseBackfill(t, e, "t1", "operator", target.ID, "bad-version", "abc", req); code != http.StatusBadRequest {
		t.Fatalf("invalid If-Match: code=%d", code)
	}
	for _, reason := range []string{"", strings.Repeat("x", 501)} {
		bad := req
		bad.Reason = reason
		if _, err := client.LinkIncidentCause(ctx, target.ID, "bad-reason-"+cpkit.NewID(), target.Version, bad); status(err) != http.StatusBadRequest {
			t.Fatalf("invalid reason error=%v", err)
		}
	}
	if _, err := other.LinkIncidentCause(ctx, target.ID, "other-tenant", target.Version, req); status(err) != http.StatusNotFound {
		t.Fatalf("cross tenant error=%v", err)
	}
	scoped := e.client("t1", "operator")
	scoped.Header.Set("X-Scope", "service://prod/other")
	if _, err := scoped.LinkIncidentCause(ctx, target.ID, "scoped", target.Version, req); status(err) != http.StatusForbidden {
		t.Fatalf("scope error=%v", err)
	}
	denied := false
	for _, entry := range e.audit.snapshot() {
		if entry.Action == "work.incident_cause.link" && entry.Outcome == "denied" && entry.ResourceID == target.ID {
			denied = true
		}
	}
	if !denied {
		t.Fatal("scope denial was not audited")
	}

	updated, err := client.LinkIncidentCause(ctx, target.ID, "validation-first", target.Version, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.LinkIncidentCause(ctx, target.ID, "stale", target.Version, req); status(err) != http.StatusPreconditionFailed {
		t.Fatalf("stale error=%v", err)
	}
	second := createTestSecondaryAction(t, e, mitigation, true)
	conflict := req
	conflict.ActionID = second.ID
	if _, err := client.LinkIncidentCause(ctx, target.ID, "conflict", updated.Version, conflict); status(err) != http.StatusConflict {
		t.Fatalf("cause conflict error=%v", err)
	}
	changedReplay := req
	changedReplay.Reason = "changed"
	if _, err := client.LinkIncidentCause(ctx, target.ID, "validation-first", target.Version, changedReplay); status(err) != http.StatusUnprocessableEntity {
		t.Fatalf("idempotency conflict error=%v", err)
	}
	code, _, header := postCauseBackfill(t, e, "t1", "operator", target.ID, "http-noop", strconv.FormatInt(updated.Version, 10), req)
	if code != http.StatusOK || header.Get("ETag") != strconv.Quote(strconv.FormatInt(updated.Version, 10)) {
		t.Fatalf("no-op code=%d ETag=%q", code, header.Get("ETag"))
	}
}

func TestIncidentCauseBackfillAPIRejectsCorruptStoredLinks(t *testing.T) {
	e := newTest(t)
	ctx := context.Background()
	client := e.client("t1", "operator")
	source, mitigation := createTestSecondarySource(t, e, client)
	act := createTestSecondaryAction(t, e, mitigation, true)
	target, err := client.CreateWork(ctx, "backfill-corrupt", workclient.CreateWork{Kind: "incident", Goal: goal})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.store.DB().ExecContext(ctx, `INSERT INTO work_subject_links
		(tenant_id, work_id, subject_kind, subject_id, created_at) VALUES (?, ?, ?, ?, ?)`,
		target.TenantID, target.ID, work.SubjectCausedByWork, source.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	req := workclient.LinkCauseRequest{IncidentID: source.ID, ActionID: act.ID, Reason: "confirmed"}
	if _, err := client.LinkIncidentCause(ctx, target.ID, "corrupt", target.Version, req); status(err) != http.StatusInternalServerError {
		t.Fatalf("corrupt links error=%v", err)
	}
}

func TestViewFailsWhenSnapshotSourcesFail(t *testing.T) {
	for _, source := range []string{"outcomes", "children", "postmortems", "causal_links"} {
		t.Run(source, func(t *testing.T) {
			e := newTest(t)
			ctx := context.Background()
			c := e.client("t1", "operator")
			parent, err := c.CreateWork(ctx, "snapshot-parent", workclient.CreateWork{Kind: "incident", Goal: goal})
			if err != nil {
				t.Fatal(err)
			}
			switch source {
			case "outcomes":
				_, err = e.store.DB().ExecContext(ctx, `DROP TABLE work_outcomes`)
			case "children":
				child, xerr := c.CreateChild(ctx, parent.ID, "snapshot-child", workclient.CreateChild{Goal: workclient.Goal{Intent: "investigate"}})
				if xerr != nil {
					t.Fatal(xerr)
				}
				_, err = e.store.DB().ExecContext(ctx, `UPDATE agent_works SET goal='{' WHERE id=?`, child.ID)
			case "postmortems":
				other, xerr := c.CreateWork(ctx, "snapshot-malformed", workclient.CreateWork{Kind: "incident", Goal: goal})
				if xerr != nil {
					t.Fatal(xerr)
				}
				_, err = e.store.DB().ExecContext(ctx, `UPDATE agent_works SET goal='{' WHERE id=?`, other.ID)
			case "causal_links":
				_, err = e.store.DB().ExecContext(ctx, `DROP TABLE work_subject_links`)
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.View(ctx, parent.ID); status(err) != http.StatusInternalServerError {
				t.Fatalf("partial snapshot reported success: %v", err)
			}
		})
	}
}

func TestProtocolMetadataOnEmptyPageAndStream(t *testing.T) {
	e := newTest(t)
	ctx := context.Background()
	c := e.client("t1", "operator")
	w, err := c.CreateWork(ctx, "metadata", workclient.CreateWork{Kind: "incident", Goal: goal})
	if err != nil {
		t.Fatal(err)
	}
	request := func(path string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.srv.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header = c.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	resp := request("/api/works/" + w.ID + "/events?protocol=1&after_seq=9999")
	var page protocol.EventPage
	err = json.NewDecoder(resp.Body).Decode(&page)
	resp.Body.Close()
	if err != nil || page.SchemaVersion != 1 || page.ContractVersion != 1 || page.MinimumReaderVersion != 1 || len(page.Items) != 0 {
		t.Fatalf("empty page metadata: %+v %v", page, err)
	}
	resp = request("/api/works/" + w.ID + "/events/stream?protocol=1")
	for _, header := range []string{protocol.HeaderSchemaVersion, protocol.HeaderContractVersion, protocol.HeaderMinimumReaderVersion} {
		if resp.Header.Get(header) != "1" {
			t.Errorf("header %s=%q", header, resp.Header.Get(header))
		}
	}
	resp.Body.Close()
	resp = request("/api/works/" + w.ID + "/events")
	var legacy map[string]json.RawMessage
	err = json.NewDecoder(resp.Body).Decode(&legacy)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := legacy["schema_version"]; ok {
		t.Fatal("legacy event page shape changed")
	}
}

// A terminal status event is not the transaction's final durable event.
func TestSubscribeDrainsTerminalTransaction(t *testing.T) {
	for _, terminal := range []work.Status{work.StatusCancelled, work.StatusSucceeded} {
		t.Run(string(terminal), func(t *testing.T) {
			e := newTest(t)
			ctx := context.Background()
			c := e.client("t1", "operator")
			w, err := c.Works().Create(ctx, "terminal-tail", workclient.CreateWork{Kind: "incident", Title: "tail", Goal: goal})
			if err != nil {
				t.Fatal(err)
			}
			liveCtx, liveCancel := context.WithTimeout(ctx, 3*time.Second)
			defer liveCancel()
			liveEvents, liveErrors := c.Subscribe(liveCtx, w.ID, 0)
			first, ok := <-liveEvents
			if !ok || first.Sequence != 1 {
				t.Fatalf("subscription failed to start: %+v", first)
			}
			if terminal == work.StatusCancelled {
				if _, err = c.Command(ctx, w.ID, "cancel-tail", work.CmdCancel, nil, "done", 0); err != nil {
					t.Fatal(err)
				}
			} else {
				for _, st := range []work.Status{work.StatusActive, work.StatusVerifying} {
					if _, err = e.store.ApplyWork(ctx, work.Mutation{TenantID: "t1", WorkID: w.ID, ActorType: "system", Status: &st}); err != nil {
						t.Fatal(err)
					}
				}
				now := time.Now().UTC()
				if _, err = e.store.ApplyWork(ctx, work.Mutation{TenantID: "t1", WorkID: w.ID, ActorType: "system", Status: &terminal, Now: now, Events: []work.NewEvent{{Type: "outcome.satisfied", Payload: map[string]any{"verdict": "SATISFIED"}}},
					Outcome: &outcome.Evaluation{SpecHash: "human", Verdict: outcome.Satisfied, RawVerdict: outcome.Satisfied, EvaluatedAt: now}}); err != nil {
					t.Fatal(err)
				}
			}
			snapshot, err := c.View(ctx, w.ID)
			if err != nil {
				t.Fatal(err)
			}
			liveLast := first.Sequence
			for ev := range liveEvents {
				if ev.Sequence != liveLast+1 {
					t.Fatalf("live gap: %d -> %d", liveLast, ev.Sequence)
				}
				liveLast = ev.Sequence
			}
			if err := <-liveErrors; err != nil || liveCtx.Err() != nil || liveLast != snapshot.LastSeq {
				t.Fatalf("live last=%d durable=%d error=%v context=%v", liveLast, snapshot.LastSeq, err, liveCtx.Err())
			}
			for _, after := range []int64{0, snapshot.LastSeq} {
				subctx, cancel := context.WithTimeout(ctx, time.Second)
				events, errs := c.Subscribe(subctx, w.ID, after)
				last := after
				for ev := range events {
					if ev.Sequence != last+1 {
						t.Errorf("gap: %d -> %d", last, ev.Sequence)
					}
					last = ev.Sequence
				}
				suberr := <-errs
				expired := subctx.Err()
				cancel()
				if suberr != nil || expired != nil || last != snapshot.LastSeq {
					t.Fatalf("after=%d last=%d durable=%d error=%v deadline=%v", after, last, snapshot.LastSeq, suberr, expired)
				}
			}
		})
	}
}

func TestIncidentViewScopeAndHandoff(t *testing.T) {
	e := newTest(t)
	ctx := context.Background()
	op := e.client("t1", "operator")
	parent, child := createTestSecondarySource(t, e, op)
	act := createTestSecondaryAction(t, e, child, true)
	viewer := e.client("t1", "viewer")
	viewer.Header.Set("X-Scope", "service://not-allowed/*")
	if _, err := viewer.View(ctx, parent.ID); status(err) != http.StatusForbidden {
		t.Errorf("out of scope view returned %v", err)
	}
	if _, err := viewer.GetWork(ctx, parent.ID); status(err) != http.StatusForbidden {
		t.Errorf("out of scope work returned %v", err)
	}
	if _, err := viewer.Events(ctx, parent.ID, 0, 10); status(err) != http.StatusForbidden {
		t.Errorf("out of scope events returned %v", err)
	}
	if _, err := viewer.Actions(ctx, child.ID); status(err) != http.StatusForbidden {
		t.Errorf("out of scope actions returned %v", err)
	}
	if _, err := viewer.GetAction(ctx, act.ID); status(err) != http.StatusForbidden {
		t.Errorf("out of scope action returned %v", err)
	}
	if _, err := viewer.Graph(ctx, child.ID); status(err) != http.StatusForbidden {
		t.Errorf("out of scope graph returned %v", err)
	}
	if items, err := viewer.ListWorks(ctx, workclient.ListFilter{Limit: 1}); err != nil || len(items) != 0 {
		t.Errorf("out of scope list returned %d works, err=%v", len(items), err)
	}
	if _, err := op.CreateWork(ctx, "other-subject", workclient.CreateWork{Kind: "incident", Goal: workclient.Goal{Intent: "compare", SubjectRefs: []string{goal.SubjectRefs[0], "service://elsewhere/red"}}}); err != nil {
		t.Fatal(err)
	}
	viewer.Header.Set("X-Scope", goal.SubjectRefs[0])
	if items, err := viewer.ListWorks(ctx, workclient.ListFilter{Limit: 1}); err != nil || len(items) != 1 || items[0].ID != child.ID && items[0].ID != parent.ID {
		t.Fatalf("scope must apply before pagination, got %v, err=%v", items, err)
	}
	view, err := viewer.View(ctx, parent.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Work.Version != parent.Version {
		t.Fatal("handoff changed the work version")
	}
	if view.Incident == nil || !slices.Contains(view.Incident.Handoff.Checks, "VERIFY_CHANGE") ||
		len(view.Incident.Handoff.Actions) != 1 || view.Incident.Handoff.Actions[0].ActionID != act.ID {
		t.Fatalf("missing pending child action in handoff: %+v", view.Incident)
	}
	if len(view.Actions) != 0 {
		t.Fatal("child must not become approvable on parent")
	}
}

func TestClosedIncidentHandoffTracksImprovements(t *testing.T) {
	e := newTest(t)
	ctx := context.Background()
	op := e.client("t1", "operator")
	w, err := op.CreateWork(ctx, "close", workclient.CreateWork{Kind: "incident", Goal: goal})
	if err != nil {
		t.Fatal(err)
	}
	w, err = op.Command(ctx, w.ID, "cancel", "cancel", nil, "test closure", w.Version)
	if err != nil {
		t.Fatal(err)
	}
	due := time.Now().UTC().Add(48 * time.Hour)
	created, err := op.Improvements(ctx, w.ID, []workclient.Improvement{{Title: "Fix alert", Owner: "checkout", Due: &due}, {Title: "Rehearse rollback"}})
	if err != nil || len(created) != 2 {
		t.Fatalf("created %v %v", created, err)
	}
	v, err := op.View(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if v.Incident == nil || !slices.Contains(v.Incident.Handoff.Checks, "ASSIGN_FOLLOW_UP") || len(v.Incident.Handoff.FollowUps) != 2 {
		t.Fatalf("missing follow-ups: %+v", v.Incident)
	}
	found := false
	for _, item := range v.Incident.Handoff.FollowUps {
		if item.WorkID == created[0].ID && item.Owner == "checkout" && item.Due != nil && item.Due.Equal(due) {
			found = true
		}
	}
	if !found {
		t.Fatalf("missing assigned follow-up: %+v", v.Incident.Handoff.FollowUps)
	}
	if _, err := e.client("other", "viewer").View(ctx, w.ID); status(err) != http.StatusNotFound {
		t.Fatalf("cross tenant %v", err)
	}
}

func TestReplanKeepsChildProvenance(t *testing.T) {
	e := newTest(t)
	ctx := context.Background()
	op := e.client("t1", "operator")
	parent, child := createTestSecondarySource(t, e, op)
	goal := workclient.Goal{Intent: "revisit the source", SubjectRefs: child.Goal.SubjectRefs, Labels: map[string]string{"parent_generation": "56", "child_key": "rca"}}
	replanned, err := op.Command(ctx, child.ID, "change", "replan", &workclient.CommandOpts{Goal: &goal}, "new observations", child.Version)
	if err != nil {
		t.Fatal(err)
	}
	if replanned.Goal.Labels["child_key"] != "mitigation" || replanned.Goal.Labels["parent_generation"] != strconv.Itoa(parent.Generation) {
		t.Fatalf("child provenance changed: %v", replanned.Goal.Labels)
	}
}

func TestImprovementAssignmentRequiresAuthorityAndCurrentVersion(t *testing.T) {
	e := newTest(t)
	ctx := t.Context()
	c := e.client("t1", "operator")
	root, err := c.CreateWork(ctx, "incident-assign", workclient.CreateWork{Kind: "incident", Goal: goal})
	if err != nil {
		t.Fatal(err)
	}
	root, err = c.Command(ctx, root.ID, "close", "cancel", nil, "closed", root.Version)
	if err != nil {
		t.Fatal(err)
	}
	items, err := c.Improvements(ctx, root.ID, []workclient.Improvement{{Title: "Check acceptance"}})
	if err != nil || len(items) != 1 {
		t.Fatal(err)
	}
	item := items[0]
	opts := &workclient.CommandOpts{Assignment: &workclient.ImprovementAssignment{Generation: item.Generation, Owner: "platform", Due: time.Now().Add(48 * time.Hour)}}
	if _, err := c.Command(ctx, item.ID, "assign", "reassign", opts, "", item.Version); status(err) != http.StatusForbidden {
		t.Fatalf("operator: %v", err)
	}
	c = e.client("t1", "operator,approver")
	assigned, err := c.Command(ctx, item.ID, "assign", "reassign", opts, "", item.Version)
	if err != nil || assigned.Goal.Labels["owner"] != "platform" {
		t.Fatalf("assignment %v %v", assigned, err)
	}
	if _, err := c.Command(ctx, item.ID, "stale", "reassign", opts, "", item.Version); err == nil {
		t.Fatal("stale assignment")
	}
	view, err := c.View(ctx, root.ID)
	if err != nil || view.Incident == nil || len(view.Incident.Handoff.FollowUps) != 1 || view.Incident.Handoff.FollowUps[0].NeedsAssignment || view.Incident.Handoff.FollowUps[0].Version != assigned.Version {
		t.Fatalf("view %+v %v", view.Incident, err)
	}
}

func TestImprovementProgressDoesNotInvalidateDiagnosis(t *testing.T) {
	e := newTest(t)
	ctx := t.Context()
	c := e.client("t1", "operator")
	root, err := c.CreateWork(ctx, "incident-progress", workclient.CreateWork{Kind: "incident", Goal: goal})
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range []work.Status{work.StatusActive, work.StatusFailed} {
		root, err = e.store.ApplyWork(ctx, work.Mutation{TenantID: root.TenantID, WorkID: root.ID, Status: &state, ActorType: "system", ActorID: "test"})
		if err != nil {
			t.Fatal(err)
		}
	}
	read := func() experience.Detail {
		t.Helper()
		d, err := (experience.Source{Ledger: e.store}).Read(ctx, root, time.Now(), false)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	before := read()
	if _, err := c.Improvements(ctx, root.ID, []workclient.Improvement{{Title: "Fix test"}}); err != nil {
		t.Fatal(err)
	}
	after := read()
	if before.Fingerprint != after.Fingerprint || after.Remediation == nil || after.Remediation.Total != 1 || after.Remediation.Complete() {
		t.Fatalf("before %s after %+v", before.Fingerprint, after)
	}
}
