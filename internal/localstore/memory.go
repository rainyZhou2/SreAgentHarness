package localstore

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/memory"
	contracts "go-sre-harness/internal/store"
)

// memoryRec keeps the tenant with the record; memory.Memory carries it in
// JSON, so the plain value is enough.
type memoryRec struct {
	Mem       memory.Memory                    `json:"mem"`
	ACL       []memory.ACLGrant                `json:"acl,omitempty"`
	Conflicts map[string]memory.ConflictRecord `json:"conflicts,omitempty"`
	// Embeddings are keyed by embedding model (Memory.Embedding is not
	// serialized), so they survive restarts and a model switch.
	Embeddings           map[string][]float32                  `json:"embeddings,omitempty"`
	EmbeddingDescriptors map[string]memory.EmbeddingDescriptor `json:"embedding_descriptors,omitempty"`
	Verifications        map[string]memory.VerificationRecord  `json:"verifications,omitempty"`
}

type incidentRec struct {
	ID            string    `json:"id"`
	TenantID      string    `json:"tenant_id"`
	ServiceID     string    `json:"service_id"`
	Environment   string    `json:"environment"`
	Status        string    `json:"status"`
	MemoryVersion int64     `json:"memory_version"`
	CreatedAt     time.Time `json:"created_at"`
}

func (s *Store) saveMemory(rec memoryRec) {
	current := s.memories[rec.Mem.ID]
	if rec.Embeddings == nil {
		rec.Embeddings = current.Embeddings
	}
	if rec.EmbeddingDescriptors == nil {
		rec.EmbeddingDescriptors = current.EmbeddingDescriptors
	}
	if rec.ACL == nil {
		rec.ACL = current.ACL
	}
	if rec.Verifications == nil {
		rec.Verifications = current.Verifications
	}
	if rec.Conflicts == nil {
		rec.Conflicts = current.Conflicts
	}
	storeEntry(s.buf, s.memories, rec.Mem.ID, rec)
	s.put("memory", rec.Mem.ID, rec.Mem.TenantID, 0, rec)
}

func newMemoryEmbeddingKey(m memory.NewMemory) string {
	if key := m.EmbeddingDescriptor.Key(); key != "" {
		return key
	}
	return m.EmbeddingModel
}

func (s *Store) saveIncident(v incidentRec) {
	storeEntry(s.buf, s.incidents, v.ID, v)
	s.put("incident", v.ID, v.TenantID, 0, v)
}

func allowedMemoryTransition(from, to string) bool {
	if to == memory.Verified || to == memory.Approved || to == memory.Superseded {
		return false
	}
	return memory.CanTransition(from, to)
}

func (s *Store) CreateMemory(ctx context.Context, m memory.NewMemory) (memory.Memory, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return createLocked(ctx, s, func() (memory.Memory, bool, error) {
		for _, rec := range s.memories {
			cur := rec.Mem
			if cur.TenantID == m.TenantID && cur.Scope == m.Scope && cur.ScopeID == m.ScopeID &&
				cur.ContentHash == m.ContentHash && cur.Status != memory.Revoked && cur.Status != memory.Superseded {
				return s.reinforceLocked(rec, m.SourceRefs), false, nil
			}
		}
		// A near-identical memory with the same subject is reinforced instead
		// of duplicated (newest first, at least as validated as the new one).
		var near *memoryRec
		for _, rec := range s.memories {
			cur := rec.Mem
			if cur.TenantID != m.TenantID || cur.Scope != m.Scope || cur.ScopeID != m.ScopeID || cur.Subject != m.Subject ||
				memory.StatusRank(cur.Status) < 0 || memory.StatusRank(cur.Status) < memory.StatusRank(m.Status) {
				continue
			}
			if memory.NearDuplicate(m, cur, rec.Embeddings[newMemoryEmbeddingKey(m)]) && (near == nil || cur.UpdatedAt.After(near.Mem.UpdatedAt)) {
				r := rec
				near = &r
			}
		}
		if near != nil {
			return s.reinforceLocked(*near, m.SourceRefs), false, nil
		}
		now := now()
		mem := memory.Memory{ID: newID(), TenantID: m.TenantID, Scope: m.Scope, ScopeID: m.ScopeID, Type: m.Type,
			Status: m.Status, Version: 1, Subject: m.Subject, Title: m.Title, Content: m.Content,
			ContentRef: m.ContentRef, ContentHash: m.ContentHash, SourceRefs: m.SourceRefs, EvidenceRefs: m.EvidenceRefs,
			Trust: m.Trust, Sensitivity: m.Sensitivity, Confidence: m.Confidence, VerifiedBy: m.VerifiedBy,
			Environment: m.Environment, ExpiresAt: m.ExpiresAt, CreatedBy: m.CreatedBy, CreatedAt: now, UpdatedAt: now,
			Embedding: m.Embedding, EmbeddingModel: m.EmbeddingModel, EmbeddingDescriptor: m.EmbeddingDescriptor,
			EmbeddingVersion: m.EmbeddingDescriptor.Version, Applicability: m.Applicability}
		memory.ApplyOwnerPreferencePublication(&mem, now)
		rec := memoryRec{Mem: mem, ACL: initialMemoryACL(m, mem.ID)}
		if key := newMemoryEmbeddingKey(m); len(m.Embedding) > 0 && key != "" {
			rec.Embeddings = map[string][]float32{key: m.Embedding}
			if m.EmbeddingDescriptor.Valid() {
				rec.EmbeddingDescriptors = map[string]memory.EmbeddingDescriptor{key: m.EmbeddingDescriptor}
			}
		}
		s.saveMemory(rec)
		shards := stringShards(m)
		storeEntry(s.buf, s.shards, mem.ID, shards)
		s.put("shard", mem.ID, mem.TenantID, 0, shards)
		return mem, true, nil
	})
}

func (s *Store) reinforceLocked(rec memoryRec, sources []string) memory.Memory {
	merged, changed := memory.MergeSources(rec.Mem.SourceRefs, sources)
	if !changed {
		return rec.Mem
	}
	t := now()
	rec.Mem.SourceRefs, rec.Mem.Reinforcements, rec.Mem.LastReinforcedAt = merged, rec.Mem.Reinforcements+1, &t
	s.saveMemory(rec)
	return rec.Mem
}

var _ memory.Updater = (*Store)(nil)
var _ memory.PersonalStore = (*Store)(nil)

func (s *Store) LiveMemoryBySubject(_ context.Context, tenantID, scope, scopeID, subject string) (memory.Memory, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var best memory.Memory
	found := false
	for _, rec := range s.memories {
		m := rec.Mem
		if m.TenantID != tenantID || m.Scope != scope || m.ScopeID != scopeID || m.Subject != subject ||
			memory.StatusRank(m.Status) < 0 {
			continue
		}
		if !found || memory.StatusRank(m.Status) > memory.StatusRank(best.Status) ||
			(memory.StatusRank(m.Status) == memory.StatusRank(best.Status) && m.UpdatedAt.After(best.UpdatedAt)) {
			best, found = m, true
		}
	}
	return best, found, nil
}

// UpdateMemory writes a new version of a live memory's content.
func (s *Store) UpdateMemory(ctx context.Context, r memory.Revision) (memory.Memory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (memory.Memory, error) {
		rec, ok := s.memories[r.ID]
		if !ok || rec.Mem.TenantID != r.TenantID {
			return memory.Memory{}, domain.ErrNotFound
		}
		cur := rec.Mem
		if r.ExpectedVersion > 0 && cur.Version != r.ExpectedVersion {
			return memory.Memory{}, domain.ErrVersionConflict
		}
		if memory.StatusRank(cur.Status) < 0 && cur.Status != "STALE" {
			return memory.Memory{}, &domain.RejectedError{Reason: "memory_not_live_" + strings.ToLower(cur.Status)}
		}
		p := r.Prepared
		if p.ContentHash == cur.ContentHash && p.Title == cur.Title {
			return cur, nil
		}
		for id, o := range s.memories {
			if id != cur.ID && o.Mem.TenantID == cur.TenantID && o.Mem.Scope == cur.Scope && o.Mem.ScopeID == cur.ScopeID &&
				o.Mem.ContentHash == p.ContentHash && o.Mem.Status != memory.Revoked && o.Mem.Status != memory.Superseded {
				return memory.Memory{}, &domain.RejectedError{Reason: "duplicate_content_of_" + id}
			}
		}
		cur.Title, cur.Content, cur.ContentRef, cur.ContentHash = p.Title, p.Content, p.ContentRef, p.ContentHash
		updatedAt := now()
		cur.SourceRefs, cur.EvidenceRefs, cur.Version, cur.UpdatedAt = p.SourceRefs, p.EvidenceRefs, cur.Version+1, updatedAt
		memory.ApplyRevisionPublication(&cur, p, updatedAt)
		emb := map[string][]float32{}
		descriptors := map[string]memory.EmbeddingDescriptor{}
		cur.EmbeddingDescriptor, cur.EmbeddingVersion = p.EmbeddingDescriptor, p.EmbeddingDescriptor.Version
		if key := newMemoryEmbeddingKey(p); len(p.Embedding) > 0 && key != "" {
			emb[key] = p.Embedding
			if p.EmbeddingDescriptor.Valid() {
				descriptors[key] = p.EmbeddingDescriptor
			}
		}
		s.saveMemory(memoryRec{Mem: cur, Embeddings: emb, EmbeddingDescriptors: descriptors})
		return cur, nil
	})
}

func (s *Store) RunInitiator(ctx context.Context, tenantID, runID string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureRunLocked(ctx, runID); err != nil {
		return "", err
	}
	r, ok := s.runs[runID]
	if !ok || r.TenantID != tenantID {
		return "", domain.ErrNotFound
	}
	if r.InitiatorType != "user" || r.InitiatorID == nil {
		return "", nil
	}
	return *r.InitiatorID, nil
}

func (s *Store) PersonalMemories(ctx context.Context, tenantID, userID string, limit int) ([]memory.Memory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 || limit > 200 {
		limit = memory.MaxPersonalMemories
	}
	var out []memory.Memory
	for _, rec := range s.memories {
		m := rec.Mem
		if m.TenantID == tenantID && m.Scope == "user" && m.ScopeID == userID &&
			memory.RecallStatus(m.Status, m.Type) && s.memoryReadableLocked(ctx, rec) &&
			(m.ExpiresAt == nil || m.ExpiresAt.After(now())) {
			out = append(out, m)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt.After(out[j].UpdatedAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func stringShards(m memory.NewMemory) []domain.MemoryShard {
	key := "org:" + m.TenantID
	if m.Scope != "organization" && m.ScopeID != "" {
		key = m.Scope + ":" + m.ScopeID
	}
	out := []domain.MemoryShard{{ShardKey: key, Weight: 1, Source: "scope"}}
	seen := map[string]bool{key: true}
	for _, sh := range m.Shards {
		if sh.ShardKey == "" || seen[sh.ShardKey] {
			continue
		}
		seen[sh.ShardKey] = true
		if sh.Weight == 0 {
			sh.Weight = 0.8
		}
		out = append(out, sh)
	}
	return out
}

func (s *Store) TransitionMemory(ctx context.Context, tenantID, id, from, to, actor, reason string) (memory.Memory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (memory.Memory, error) {
		rec, ok := s.memories[id]
		if !ok || rec.Mem.TenantID != tenantID {
			return memory.Memory{}, domain.ErrNotFound
		}
		cur := rec.Mem
		if from != "" && cur.Status != from {
			return memory.Memory{}, domain.ErrVersionConflict
		}
		if !allowedMemoryTransition(cur.Status, to) {
			return memory.Memory{}, &domain.RejectedError{Reason: fmt.Sprintf("invalid_transition_%s_to_%s", cur.Status, to)}
		}
		s.transitionMemoryLocked(&cur, to, actor, reason)
		return cur, nil
	})
}

func (s *Store) GetMemory(ctx context.Context, tenantID, id string) (memory.Memory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.memories[id]
	if !ok || rec.Mem.TenantID != tenantID || !s.memoryReadableLocked(ctx, rec) {
		return memory.Memory{}, domain.ErrNotFound
	}
	return rec.Mem, nil
}

func (s *Store) ListMemories(ctx context.Context, tenantID string, f contracts.MemoryFilter) ([]memory.Memory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 100
	}
	q := strings.ToLower(strings.TrimSpace(f.Query))
	var out []memory.Memory
	for _, rec := range s.memories {
		m := rec.Mem
		if m.TenantID != tenantID || !s.memoryReadableLocked(ctx, rec) {
			continue
		}
		if f.Status != "" && m.Status != f.Status {
			continue
		}
		if f.Scope != "" && m.Scope != f.Scope {
			continue
		}
		if f.ScopeID != "" && m.ScopeID != f.ScopeID {
			continue
		}
		if q != "" && !strings.Contains(strings.ToLower(m.Title+"\n"+m.Content+"\n"+m.Subject), q) {
			continue
		}
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt.After(out[j].UpdatedAt) })
	if len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, nil
}

func (s *Store) MemoryCandidates(ctx context.Context, q memory.CandidateQuery) ([]memory.Candidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	limit := q.Limit
	if limit <= 0 {
		limit = 500
	}
	allowed := map[string]bool{"public": true, "internal": true}
	if q.MaxSensitivity == "restricted" {
		allowed["restricted"] = true
	} else if q.MaxSensitivity == "public" {
		allowed = map[string]bool{"public": true}
	}
	services := map[string]bool{}
	for _, svc := range q.Services {
		services[svc] = true
	}
	shards := map[string]bool{}
	for _, sh := range q.Shards {
		shards[sh] = true
	}
	text := strings.ToLower(strings.TrimSpace(q.Text))
	// Tokenize splits CJK text into bigrams, so Chinese queries match by part.
	terms := uniqueTerms(memory.Tokenize(text), 32)
	matches, err := s.searchMemory(ctx, q.TenantID, terms)
	if err != nil {
		return nil, err
	}
	embeddingKey := q.EmbeddingDescriptor.Key()
	if embeddingKey == "" {
		embeddingKey = q.EmbeddingModel
	}
	var out []memory.Candidate
	for _, rec := range s.memories {
		m := rec.Mem
		if m.TenantID != q.TenantID || !memory.RecallStatus(m.Status, m.Type) || !allowed[m.Sensitivity] ||
			!s.memoryReadableLocked(ctx, rec) {
			continue
		}
		if m.ExpiresAt != nil && !m.ExpiresAt.After(now()) {
			continue
		}
		switch m.Scope {
		case "organization", "agent":
		case "service":
			if !services[m.ScopeID] {
				continue
			}
		case "incident":
			if q.IncidentID == "" || m.ScopeID != q.IncidentID {
				continue
			}
		default:
			continue
		}
		shardWeight := 1.0
		if len(shards) > 0 {
			shardWeight = 0
			for _, sh := range s.shards[m.ID] {
				if shards[sh.ShardKey] && sh.Weight > shardWeight {
					shardWeight = sh.Weight
				}
			}
		}
		rank := 0.0
		if text != "" && (matches == nil || matches[m.ID]) {
			hay := strings.ToLower(m.Title + "\n" + m.Content + "\n" + m.Subject)
			for _, term := range terms {
				if strings.Contains(hay, term) {
					rank++
				}
			}
		}
		m.Embedding = rec.Embeddings[embeddingKey]
		m.EmbeddingDescriptor = rec.EmbeddingDescriptors[embeddingKey]
		if len(m.Embedding) > 0 && !m.EmbeddingDescriptor.Valid() && q.EmbeddingDescriptor.Valid() {
			legacy := memory.LegacyEmbeddingDescriptor(q.EmbeddingModel, len(m.Embedding))
			if legacy.Comparable(q.EmbeddingDescriptor) {
				m.EmbeddingDescriptor = legacy
			}
		}
		out = append(out, memory.Candidate{Memory: m, FTSRank: rank, ShardWeight: shardWeight})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].FTSRank == out[j].FTSRank {
			return out[i].UpdatedAt.After(out[j].UpdatedAt)
		}
		return out[i].FTSRank > out[j].FTSRank
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *Store) PutServiceDependency(ctx context.Context, tenantID, service, dependsOn, relation string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		key := tenantID + "/" + service
		if s.serviceDeps[key] == nil {
			storeEntry(s.buf, s.serviceDeps, key, map[string]string{})
		}
		storeEntry(s.buf, s.serviceDeps[key], dependsOn, relation)
		s.put("servicedep", key+"/"+dependsOn, tenantID, 0,
			map[string]string{"tenant_id": tenantID, "service": service, "depends_on": dependsOn, "relation": relation})
		return nil
	})
}

func (s *Store) ServiceDependencies(ctx context.Context, tenantID, service string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for dep := range s.serviceDeps[tenantID+"/"+service] {
		out = append(out, dep)
	}
	sort.Strings(out)
	return out, nil
}

func (s *Store) KnownServices(ctx context.Context, tenantID string, limit int) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	seen := map[string]bool{}
	for _, rec := range s.memories {
		if rec.Mem.TenantID == tenantID && rec.Mem.Scope == "service" && rec.Mem.ScopeID != "" {
			seen[rec.Mem.ScopeID] = true
		}
	}
	for _, inc := range s.incidents {
		if inc.TenantID == tenantID && inc.ServiceID != "" {
			seen[inc.ServiceID] = true
		}
	}
	for key, m := range s.serviceDeps {
		if strings.HasPrefix(key, tenantID+"/") {
			seen[strings.TrimPrefix(key, tenantID+"/")] = true
			for dep := range m {
				seen[dep] = true
			}
		}
	}
	out := make([]string, 0, len(seen))
	for svc := range seen {
		out = append(out, svc)
	}
	sort.Strings(out)
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *Store) ServiceShards(ctx context.Context, tenantID string, services []string, limit int) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	want := map[string]bool{}
	for _, svc := range services {
		want[svc] = true
	}
	seen := map[string]bool{}
	for _, rec := range s.memories {
		m := rec.Mem
		if m.TenantID != tenantID || m.Scope != "service" || !want[m.ScopeID] {
			continue
		}
		for _, sh := range s.shards[m.ID] {
			if strings.HasPrefix(sh.ShardKey, "capability:") {
				seen[sh.ShardKey] = true
			}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *Store) RunIncident(ctx context.Context, tenantID, runID string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureRunLocked(ctx, runID); err != nil {
		return "", err
	}
	r, ok := s.runs[runID]
	if !ok || r.TenantID != tenantID || r.IncidentID == nil {
		return "", domain.ErrNotFound
	}
	return *r.IncidentID, nil
}

func (s *Store) PutFeedback(ctx context.Context, tenantID, runID string, f memory.Feedback) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		if err := s.requeueConsolidationLocked(ctx, tenantID, runID); err != nil {
			return err
		}
		s.put("feedback", runID+"/"+f.ActorID, tenantID, 0, f)
		if f.RootCauseCorrect != nil {
			moves := [][2]string{}
			if !*f.RootCauseCorrect {
				moves = [][2]string{{memory.StatusCandidate, memory.Revoked}, {memory.Verified, memory.Stale}, {memory.Approved, memory.Stale}}
			}
			for _, rec := range s.memories {
				m := rec.Mem
				if m.TenantID != tenantID || !containsString(m.SourceRefs, "run:"+runID) {
					continue
				}
				for _, mv := range moves {
					if m.Status == mv[0] {
						m.Status, m.UpdatedAt = mv[1], now()
						s.saveMemory(memoryRec{Mem: m})
						break
					}
				}
			}
		}
		return nil
	})
}

func (s *Store) ListFeedback(ctx context.Context, tenantID, runID string) ([]memory.Feedback, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []memory.Feedback
	err := visitObjects(ctx, s.db, `SELECT data FROM objects WHERE kind='feedback' AND parent=? AND substr(id,1,instr(id,'/')-1)=?`, func(f memory.Feedback) bool { out = append(out, f); return true }, tenantID, runID)
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ActorID < out[j].ActorID })
	return out, nil
}

func (s *Store) InsertExperience(ctx context.Context, e memory.Experience) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (bool, error) {
		key := e.TenantID + "/" + e.RunID
		var exists bool
		if err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM objects WHERE kind='experience' AND id=?)", key).Scan(&exists); err != nil {
			return false, err
		}
		if exists {
			return false, nil
		}
		v := contracts.ExperienceView{ID: newID(), RunID: e.RunID, Outcome: e.Outcome, LessonsRef: e.LessonsRef,
			QualityState: e.QualityState, CreatedAt: now()}

		s.put("experience", key, e.TenantID, 0, struct {
			TenantID string                   `json:"tenant_id"`
			View     contracts.ExperienceView `json:"view"`
		}{e.TenantID, v})
		return true, nil
	})
}

func (s *Store) ListExperiences(ctx context.Context, tenantID, runID string) ([]contracts.ExperienceView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []contracts.ExperienceView
	query := `SELECT data FROM objects WHERE kind='experience' AND parent=?`
	args := []any{tenantID}
	if runID != "" {
		query += " AND id=?"
		args = append(args, tenantID+"/"+runID)
	}
	query += ` ORDER BY rtrim(json_extract(data,'$.view.created_at'),'Z') DESC,id LIMIT 200`
	err := visitObjects(ctx, s.db, query, func(rec struct {
		View contracts.ExperienceView `json:"view"`
	}) bool {
		out = append(out, rec.View)
		return true
	}, args...)
	return out, err
}

func (s *Store) CreateIncident(ctx context.Context, tenantID, serviceID, environment string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (string, error) {
		v := incidentRec{ID: newID(), TenantID: tenantID, ServiceID: serviceID, Environment: environment,
			Status: "OPEN", CreatedAt: now()}
		s.saveIncident(v)
		return v.ID, nil
	})
}

func (s *Store) AppendIncidentEvent(ctx context.Context, tenantID, incidentID string, e contracts.IncidentEvent, expected *int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (int64, error) {
		inc, ok := s.incidents[incidentID]
		if !ok || inc.TenantID != tenantID {
			return 0, domain.ErrNotFound
		}
		if expected != nil && *expected != inc.MemoryVersion {
			return 0, domain.ErrVersionConflict
		}
		inc.MemoryVersion++
		if e.Trust == "" {
			e.Trust = "T2"
		}
		e.Version, e.CreatedAt = inc.MemoryVersion, now()
		s.saveIncident(inc)
		storeEntry(s.buf, s.incidentEvents, incidentID, append(s.incidentEvents[incidentID], e))
		s.put("incidentevent", fmt.Sprintf("%s/%d", incidentID, e.Version), incidentID, e.Version, e)
		return e.Version, nil
	})
}

func (s *Store) ListIncidentEvents(ctx context.Context, tenantID, incidentID string, upTo int64) ([]contracts.IncidentEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inc, ok := s.incidents[incidentID]
	if !ok || inc.TenantID != tenantID {
		return nil, domain.ErrNotFound
	}
	var out []contracts.IncidentEvent
	for _, e := range s.incidentEvents[incidentID] {
		if upTo == 0 || e.Version <= upTo {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	return out, nil
}

func containsString(xs []string, want string) bool {
	for _, x := range xs {
		if x == want {
			return true
		}
	}
	return false
}

var _ = json.Marshal

func uniqueTerms(in []string, max int) []string {
	seen := map[string]bool{}
	var out []string
	for _, t := range in {
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
			if len(out) == max {
				break
			}
		}
	}
	return out
}

var _ memory.IndexStore = (*Store)(nil)

func (s *Store) MemoriesToIndex(_ context.Context, descriptor memory.EmbeddingDescriptor, limit int) ([]memory.IndexItem, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !descriptor.Valid() {
		return nil, nil
	}
	key := descriptor.Key()
	var out []memory.IndexItem
	for _, rec := range s.memories {
		m := rec.Mem
		switch m.Status {
		case memory.StatusCandidate, memory.Verified, memory.Approved, memory.Contested, memory.Stale:
		default:
			continue
		}
		if _, ok := rec.Embeddings[key]; ok {
			continue
		}
		out = append(out, memory.IndexItem{TenantID: m.TenantID, ID: m.ID, Version: m.Version, Title: m.Title,
			Content: m.Content, Subject: m.Subject, NeedEmbedding: true})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *Store) PutMemoryIndex(ctx context.Context, it memory.IndexItem, descriptor memory.EmbeddingDescriptor, emb []float32, _ string) error {
	if !descriptor.Matches(emb) {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error {
		rec, ok := s.memories[it.ID]
		if !ok || rec.Mem.TenantID != it.TenantID || rec.Mem.Version != it.Version {
			return nil
		}
		if rec.Embeddings == nil {
			rec.Embeddings = map[string][]float32{}
		}
		if rec.EmbeddingDescriptors == nil {
			rec.EmbeddingDescriptors = map[string]memory.EmbeddingDescriptor{}
		}
		key := descriptor.Key()
		if existing, ok := rec.Embeddings[key]; ok && slices.Equal(existing, emb) {
			return nil
		}
		storeEntry(s.buf, rec.Embeddings, key, append([]float32(nil), emb...))
		storeEntry(s.buf, rec.EmbeddingDescriptors, key, descriptor)
		s.saveMemory(rec)
		return nil
	})
}

// RecordMemoryOutcome records a machine-verified Work outcome for a memory,
// once per (memory, Work).
func (s *Store) RecordMemoryOutcome(ctx context.Context, tenantID, memoryID, workID string, success bool, _ string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (bool, error) {
		rec, ok := s.memories[memoryID]
		if !ok || rec.Mem.TenantID != tenantID {
			return false, nil
		}
		key := memoryID + "|" + workID
		if s.memOutcomes == nil {
			s.memOutcomes = map[string]bool{}
		}
		if s.memOutcomes[key] {
			return false, nil
		}
		storeEntry(s.buf, s.memOutcomes, key, true)
		s.put("memory_outcome", key, tenantID, 0, success)
		t := now()
		if success {
			rec.Mem.Verification.SuccessCount++
		} else {
			rec.Mem.Verification.FailureCount++
		}
		rec.Mem.Verification.LastVerifiedAt = &t
		s.saveMemory(rec)
		return true, nil
	})
}

// SetMemoryApplicability replaces a memory's applicability.
func (s *Store) SetMemoryApplicability(ctx context.Context, tenantID, id, _ string, a memory.Applicability) (memory.Memory, error) {
	if err := a.Normalize(); err != nil {
		return memory.Memory{}, &domain.RejectedError{Reason: err.Error()}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (memory.Memory, error) {
		rec, ok := s.memories[id]
		if !ok || rec.Mem.TenantID != tenantID {
			return memory.Memory{}, domain.ErrNotFound
		}
		rec.Mem.Applicability, rec.Mem.UpdatedAt = &a, now()
		s.saveMemory(rec)
		return rec.Mem, nil
	})
}

func (s *Store) transitionMemoryLocked(m *memory.Memory, to, actor, reason string) {
	from := m.Status
	m.Status, m.UpdatedAt = to, now()
	s.saveMemory(memoryRec{Mem: *m})
	s.put("memory_audit", newID(), m.TenantID, 0, map[string]any{"action": "memory.transition", "memory_id": m.ID, "from": from, "to": to, "actor": actor, "reason": reason})
}

func (s *Store) ExpireMemories(ctx context.Context, at time.Time, limit int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (int64, error) {
		var n int64
		for _, rec := range s.memories {
			m := rec.Mem
			if (m.Status == memory.Verified || m.Status == memory.Approved) && m.ExpiresAt != nil && !m.ExpiresAt.After(at) && allowedMemoryTransition(m.Status, memory.Stale) {
				s.transitionMemoryLocked(&m, memory.Stale, "retention", "expired")
				n++
				if limit > 0 && n >= int64(limit) {
					break
				}
			}
		}
		return n, nil
	})
}
