package cpsql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/evidence"
	"go-sre-harness/internal/work"
)

func TestLegacyHypothesisWritesFailClosed(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := context.Background(), tenant()
		w := mustCreate(t, s, tn)
		h := evidence.Hypothesis{ID: cpkit.NewID(), TenantID: tn, WorkID: w.ID, Statement: "bad deploy", Supporting: []string{"invented"}, Status: evidence.HypSupported}
		got, err := s.UpsertHypothesis(ctx, h, 0)
		if err != nil || got.Status != evidence.HypInconclusive || got.Decision != nil {
			t.Fatalf("unadjudicated references must fail closed: %+v, %v", got, err)
		}
		got.Decision = &evidence.DecisionVerdict{DecisionScope: evidence.DecisionScope{TenantID: tn, WorkID: w.ID, Generation: w.Generation},
			DecisionKey: got.Key, Profile: evidence.DecisionProfile, ProfileVersion: 1, AdjudicatorVersion: evidence.AdjudicatorVersion,
			Verdict: evidence.DecisionConfirmed, IndependentSupportCount: 1, AcceptedEvidenceRefs: []string{"invented"}, InputDigest: "forged", AdjudicatedAt: t0}
		updated, err := s.UpsertHypothesis(ctx, got, got.Version)
		if err != nil || updated.Status != evidence.HypInconclusive || updated.Decision != nil {
			t.Fatalf("legacy API trusted a caller verdict: %+v %v", updated, err)
		}
	})
}

func decisionMutation(t *testing.T, w work.Work) work.Mutation {
	t.Helper()
	scope := evidence.DecisionScope{TenantID: w.TenantID, WorkID: w.ID, Generation: w.Generation}
	syn, hs, err := evidence.Adjudicate(scope, []evidence.ResultEnvelope{{RunID: cpkit.NewID(), AgentRole: "investigator", Status: "COMPLETED", Hypotheses: []evidence.ResultHypothesis{{Statement: "bad deploy"}, {Statement: "resource pressure"}}}}, nil, t0)
	if err != nil {
		t.Fatal(err)
	}
	return work.Mutation{TenantID: w.TenantID, WorkID: w.ID, ExpectedVersion: w.Version, ActorType: "system", Now: t0,
		Findings: syn.Findings, Hypotheses: hs, StageState: json.RawMessage(`{"adjudicated":true}`),
		Events: []work.NewEvent{{Type: "test.stage_advanced"}}}
}

func assertDecisionRollback(t *testing.T, s *Store, w work.Work) {
	t.Helper()
	ctx := context.Background()
	got, err := s.GetWork(ctx, w.TenantID, w.ID)
	if err != nil || got.Version != w.Version || got.LastSeq != w.LastSeq || string(got.StageState) != string(w.StageState) {
		t.Fatalf("work changed after failed batch: %+v %v", got, err)
	}
	fs, err := s.ListFindings(ctx, w.TenantID, w.ID, 100)
	if err != nil || len(fs) != 0 {
		t.Fatalf("partial findings: %+v %v", fs, err)
	}
	hs, err := s.ListHypotheses(ctx, w.TenantID, w.ID)
	if err != nil || len(hs) != 0 {
		t.Fatalf("partial decisions: %+v %v", hs, err)
	}
	evs, err := s.ListWorkEvents(ctx, w.TenantID, w.ID, w.LastSeq, 100)
	if err != nil || len(evs) != 0 {
		t.Fatalf("partial events: %+v %v", evs, err)
	}
}

func TestDecisionBatchCommitAndRetry(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := context.Background(), tenant()
		w := mustCreate(t, s, tn)
		m := decisionMutation(t, w)
		got, err := s.ApplyWork(ctx, m)
		if err != nil || got.Version != w.Version+1 {
			t.Fatalf("commit: %+v %v", got, err)
		}
		fs, err := s.ListFindings(ctx, tn, w.ID, 100)
		if err != nil || len(fs) != 2 {
			t.Fatalf("findings: %+v %v", fs, err)
		}
		hs, err := s.ListHypotheses(ctx, tn, w.ID)
		if err != nil || len(hs) != 2 {
			t.Fatalf("hypotheses: %+v %v", hs, err)
		}
		for _, h := range hs {
			if !cpkit.ValidID(h.ID) || h.Version != 1 || !h.Decision.CurrentFor(evidence.DecisionScope{TenantID: tn, WorkID: w.ID, Generation: w.Generation}, h.Key) {
				t.Fatalf("missing persisted decision: %+v", h)
			}
		}
		evs, err := s.ListWorkEvents(ctx, tn, w.ID, w.LastSeq, 100)
		if err != nil || len(evs) != 2 || evs[1].Type != "work.decision_adjudicated" {
			t.Fatalf("events: %+v %v", evs, err)
		}
		if _, err := s.ApplyWork(ctx, m); !errors.Is(err, work.ErrVersionConflict) {
			t.Fatalf("retry must not duplicate: %v", err)
		}
		m.ExpectedVersion, m.Hypotheses = got.Version, hs
		updated, err := s.ApplyWork(ctx, m)
		if err != nil {
			t.Fatal(err)
		}
		fs, err = s.ListFindings(ctx, tn, w.ID, 100)
		if err != nil || len(fs) != 2 {
			t.Fatalf("finding dedup: %+v %v", fs, err)
		}
		hs, err = s.ListHypotheses(ctx, tn, w.ID)
		if err != nil || len(hs) != 2 || hs[0].Version != 2 {
			t.Fatalf("CAS update: %+v %v", hs, err)
		}
		m.ExpectedVersion = updated.Version
		if _, err := s.ApplyWork(ctx, m); !errors.Is(err, evidence.ErrVersionConflict) {
			t.Fatalf("stale hypothesis CAS: %v", err)
		}
	})
}

func TestDecisionBatchRollback(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		for _, failure := range []string{"second finding", "second hypothesis"} {
			t.Run(failure, func(t *testing.T) {
				w := mustCreate(t, s, tenant())
				m := decisionMutation(t, w)
				if failure == "second finding" {
					m.Findings[1].Verdict = "invalid"
				} else {
					m.Hypotheses[1].Version = 99
				}
				if _, err := s.ApplyWork(context.Background(), m); err == nil {
					t.Fatal("invalid batch accepted")
				}
				assertDecisionRollback(t, s, w)
			})
		}
	})
}

func TestDecisionBatchRejectsStaleAndForeignWrites(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		for _, failure := range []string{"no work CAS", "stale work CAS", "lost lease", "expired lease", "stale generation", "foreign decision", "foreign hypothesis", "foreign finding", "finding generation", "missing decision", "empty decision key", "generation change"} {
			t.Run(failure, func(t *testing.T) {
				w := mustCreate(t, s, tenant())
				m := decisionMutation(t, w)
				switch failure {
				case "no work CAS":
					m.ExpectedVersion = 0
				case "stale work CAS":
					m.ExpectedVersion++
				case "lost lease":
					m.LeaseOwner, m.LeaseEpoch = "absent", 1
				case "expired lease":
					m.LeaseOwner, m.LeaseEpoch = "owner", 1
					if _, err := s.db.ExecContext(context.Background(), s.q(`UPDATE agent_works SET lease_owner=?, lease_until=?, lease_epoch=1 WHERE tenant_id=? AND id=?`), "owner", s.t(t0.Add(-time.Second)), w.TenantID, w.ID); err != nil {
						t.Fatal(err)
					}
				case "stale generation":
					m.Hypotheses[1].Decision.Generation++
				case "foreign decision":
					m.Hypotheses[1].Decision.TenantID = "other"
				case "foreign hypothesis":
					m.Hypotheses[1].WorkID = cpkit.NewID()
				case "foreign finding":
					m.Findings[1].TenantID = "other"
				case "finding generation":
					m.Findings[1].Generation++
				case "missing decision":
					m.Hypotheses[1].Decision = nil
				case "empty decision key":
					m.Hypotheses[1].Key, m.Hypotheses[1].Decision.DecisionKey = "", ""
				case "generation change":
					gen := w.Generation + 1
					m.Generation = &gen
				}
				if _, err := s.ApplyWork(context.Background(), m); err == nil {
					t.Fatal("unsafe batch accepted")
				}
				assertDecisionRollback(t, s, w)
			})
		}
	})
}

func TestLegacyHypothesisJSONRead(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := context.Background(), tenant()
		w := mustCreate(t, s, tn)
		h, err := s.UpsertHypothesis(ctx, evidence.Hypothesis{ID: cpkit.NewID(), TenantID: tn, WorkID: w.ID, Statement: "legacy"}, 0)
		if err != nil {
			t.Fatal(err)
		}
		body := map[string]any{"id": h.ID, "tenant_id": tn, "work_id": w.ID, "key": h.Key, "statement": h.Statement, "status": "SUPPORTED"}
		if _, err := s.db.ExecContext(ctx, s.q(`UPDATE work_hypotheses SET record=? WHERE tenant_id=? AND work_id=?`), js(body), tn, w.ID); err != nil {
			t.Fatal(err)
		}
		hs, err := s.ListHypotheses(ctx, tn, w.ID)
		if err != nil || len(hs) != 1 || hs[0].Decision != nil || hs[0].Version != 1 || hs[0].Status != evidence.HypInconclusive {
			t.Fatalf("legacy read: %+v %v", hs, err)
		}
	})
}

func TestDecisionBatchRejectsForgedVerdict(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		w := mustCreate(t, s, tenant())
		m := decisionMutation(t, w)
		d := m.Hypotheses[1].Decision
		d.Verdict, d.IndependentSupportCount = evidence.DecisionConfirmed, 1
		d.AcceptedEvidenceRefs = []string{"evidence:invented"}
		if _, err := s.ApplyWork(context.Background(), m); !errors.Is(err, evidence.ErrInvalid) {
			t.Fatalf("fabricated confirmation accepted: %v", err)
		}
		assertDecisionRollback(t, s, w)
	})
}

func TestDecisionBatchBindsDurableEvidenceAndClaim(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		for _, change := range []string{"missing record", "changed quality", "omitted superseder", "omitted alias", "statement", "category", "support refs", "finding verdict", "missing finding", "unrelated record"} {
			t.Run(change, func(t *testing.T) {
				ctx := context.Background()
				w := mustCreate(t, s, tenant())
				r := evidence.Record{ID: cpkit.NewID(), TenantID: w.TenantID, WorkID: w.ID, SourceType: evidence.SourceMetric, SourceRef: "obs://metric", ContentHash: "observation", TrustTier: "T2", Quality: evidence.QualityValid, Relation: evidence.RelCausedBy, CapturedAt: t0}
				if change != "missing record" {
					if change == "changed quality" {
						r.Quality = evidence.QualityStale
					}
					var err error
					r, _, err = s.AddEvidence(ctx, r)
					if err != nil {
						t.Fatal(err)
					}
				}
				r.Quality = evidence.QualityValid
				for _, mode := range []string{"omitted superseder", "omitted alias", "unrelated record"} {
					if change != mode {
						continue
					}
					extra := r
					extra.ID, extra.ContentHash = cpkit.NewID(), "extra"
					if mode != "omitted alias" {
						extra.SourceRef = "obs://extra"
					}
					if mode == "omitted superseder" {
						extra.Supersedes = r.ID
					}
					if _, _, err := s.AddEvidence(ctx, extra); err != nil {
						t.Fatal(err)
					}
				}
				syn, hs, err := evidence.Adjudicate(evidence.DecisionScope{TenantID: w.TenantID, WorkID: w.ID, Generation: w.Generation}, []evidence.ResultEnvelope{{RunID: cpkit.NewID(), AgentRole: "investigator", Status: "COMPLETED", Hypotheses: []evidence.ResultHypothesis{{Statement: "bad deploy", Category: evidence.CatContributing, Supports: []string{r.SourceRef}}}}}, []evidence.Record{r}, t0)
				if err != nil {
					t.Fatal(err)
				}
				switch change {
				case "statement":
					hs[0].Statement = "unrelated cause"
				case "category":
					hs[0].Category = evidence.CatRootCause
				case "support refs":
					hs[0].Supporting = []string{"invented"}
				case "missing finding":
					syn.Findings = nil
				case "finding verdict":
					syn.Findings[0].Verdict = evidence.FindingRefuted
				}
				_, err = s.ApplyWork(ctx, work.Mutation{TenantID: w.TenantID, WorkID: w.ID, ExpectedVersion: w.Version, ActorType: "system", Now: t0, Findings: syn.Findings, Hypotheses: hs})
				if change == "unrelated record" {
					if err != nil {
						t.Fatal(err)
					}
					return
				}
				if !errors.Is(err, evidence.ErrInvalid) {
					t.Fatalf("unbound %s accepted: %v", change, err)
				}
				assertDecisionRollback(t, s, w)
			})
		}
	})
}

func TestDecisionObservationAtomicity(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx := t.Context()
		w := mustCreate(t, s, tenant())
		m := decisionMutation(t, w)
		r := evidence.Record{TenantID: w.TenantID, WorkID: w.ID, SourceType: evidence.SourceExperiment, SourceRef: "experiment:1:id", Claims: []string{"a"}, TrustTier: "T1", Relation: evidence.RelCausedBy, Kind: evidence.KindObservation, Quality: evidence.QualityValid}
		if err := r.Normalize(t0); err != nil {
			t.Fatal(err)
		}
		m.DecisionEvidence = &r
		if _, err := s.ApplyWork(ctx, m); err == nil {
			t.Fatal("unreferenced experiment")
		}
		if got, err := s.ListEvidence(ctx, w.TenantID, w.ID, 20); err != nil || len(got) != 0 {
			t.Fatal("partial ledger", got, err)
		}
		syn, hs, err := evidence.Adjudicate(evidence.DecisionScope{TenantID: w.TenantID, WorkID: w.ID, Generation: w.Generation}, []evidence.ResultEnvelope{{RunID: r.ID, AgentRole: "experiment", Status: "COMPLETED", Hypotheses: []evidence.ResultHypothesis{{Statement: "a", Supports: []string{"evidence:" + r.ID}}}}}, []evidence.Record{r}, t0)
		if err != nil {
			t.Fatal(err)
		}
		m.Hypotheses = hs
		m.Findings = nil
		if _, err := s.ApplyWork(ctx, m); err == nil {
			t.Fatal("missing findings")
		}
		if got, err := s.ListEvidence(ctx, w.TenantID, w.ID, 20); err != nil || len(got) != 0 {
			t.Fatal("partial ledger", got, err)
		}
		m.Findings = syn.Findings
		m.Command = &work.CommandRecord{Key: "experiment", Type: "record_reproduction", RequestHash: r.ContentHash}
		for _, first := range []bool{true, false} {
			if _, created, err := s.ApplyCommand(ctx, m); err != nil || created != first {
				t.Fatal(created, err)
			}
		}
		if got, err := s.ListEvidence(ctx, w.TenantID, w.ID, 20); err != nil || len(got) != 1 {
			t.Fatal("evidence", got, err)
		}
	})
}

func TestDecisionAuditSpansEventsAtomically(t *testing.T) {
	forEachStore(t, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		w := mustCreate(t, s, tn)
		scope := evidence.DecisionScope{TenantID: tn, WorkID: w.ID, Generation: w.Generation}
		var envs []evidence.ResultEnvelope
		for i := range 42 {
			envs = append(envs, evidence.ResultEnvelope{RunID: cpkit.NewID(), AgentRole: "investigator", Status: "COMPLETED", Hypotheses: []evidence.ResultHypothesis{{Statement: fmt.Sprintf("cause %d %s", i, strings.Repeat("x", 900))}}})
		}
		syn, hs, err := evidence.Adjudicate(scope, envs, nil, t0)
		if err != nil {
			t.Fatal(err)
		}
		m := decisionMutation(t, w)
		m.Findings, m.Hypotheses = syn.Findings, hs
		if _, err := s.ApplyWork(ctx, m); err != nil {
			t.Fatal(err)
		}
		evs, err := s.ListWorkEvents(ctx, tn, w.ID, w.LastSeq, 100)
		if err != nil || len(evs) < 3 {
			t.Fatalf("events=%d err=%v", len(evs), err)
		}
		count := 0
		for i, e := range evs[1:] {
			var v struct {
				Part      int                        `json:"part"`
				Parts     int                        `json:"parts"`
				Decisions []evidence.DecisionVerdict `json:"decisions"`
			}
			if json.Unmarshal(e.Payload, &v) != nil || e.Type != "work.decision_adjudicated" || len(e.Payload) > 64<<10 || v.Part != i+1 || v.Parts != len(evs)-1 || len(v.Decisions) == 0 {
				t.Fatalf("invalid audit part %d", i)
			}
			for _, d := range v.Decisions {
				if count >= len(hs) || !d.CurrentFor(scope, hs[count].Key) {
					t.Fatalf("invalid decision %d", count)
				}
				count++
			}
		}
		if count != len(hs) {
			t.Fatalf("decisions %d, want %d", count, len(hs))
		}
		if _, err := s.ApplyWork(ctx, m); !errors.Is(err, work.ErrVersionConflict) {
			t.Fatalf("retry: %v", err)
		}
	})
}
