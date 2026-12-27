package api

import (
	"context"
	"encoding/json"

	"go-sre-harness/internal/memory"
	"go-sre-harness/internal/security"
	contracts "go-sre-harness/internal/store"
)

type securedMemoryStore struct {
	MemoryStore
	authorizer security.Authorizer
	writer     memory.WriterStore
	governance memory.GovernanceStore
}

func WithMemorySecurity(next MemoryStore, authorizer security.Authorizer) MemoryStore {
	return securedMemoryStore{MemoryStore: next, authorizer: authorizer, writer: memory.WithSecurityWriter(next, authorizer),
		governance: memory.WithSecurityGovernanceStore(next, authorizer)}
}

func (s securedMemoryStore) CreateMemory(ctx context.Context, value memory.NewMemory) (memory.Memory, bool, error) {
	return s.writer.CreateMemory(ctx, value)
}

func (s securedMemoryStore) TransitionMemory(ctx context.Context, tenantID, id, from, to, actor, reason string) (memory.Memory, error) {
	return s.writer.TransitionMemory(ctx, tenantID, id, from, to, actor, reason)
}

func (s securedMemoryStore) VerifyMemory(ctx context.Context, input memory.VerificationInput, verifier, idempotencyKey string) (memory.VerificationRecord, memory.Memory, error) {
	return s.governance.VerifyMemory(ctx, input, verifier, idempotencyKey)
}

func (s securedMemoryStore) ApproveMemory(ctx context.Context, tenantID, id string, expectedVersion int64, approver string) (memory.Memory, error) {
	return s.governance.ApproveMemory(ctx, tenantID, id, expectedVersion, approver)
}

func (s securedMemoryStore) GetMemory(ctx context.Context, tenant, id string) (memory.Memory, error) {
	return s.governance.GetMemory(ctx, tenant, id)
}
func (s securedMemoryStore) UpdateMemory(ctx context.Context, r memory.Revision) (memory.Memory, error) {
	if err := memory.AuthorizeRevision(ctx, s.authorizer, r); err != nil {
		return memory.Memory{}, err
	}
	return s.MemoryStore.UpdateMemory(ctx, r)
}
func (s securedMemoryStore) LiveMemoryBySubject(ctx context.Context, tenant, scope, scopeID, subject string) (memory.Memory, bool, error) {
	if err := memory.AuthorizeReadRequest(ctx, s.authorizer, tenant, "memory://subject", scope+"\x00"+scopeID+"\x00"+subject); err != nil {
		return memory.Memory{}, false, err
	}
	return s.MemoryStore.LiveMemoryBySubject(ctx, tenant, scope, scopeID, subject)
}
func (s securedMemoryStore) PersonalMemories(ctx context.Context, tenant, user string, limit int) ([]memory.Memory, error) {
	if err := memory.AuthorizeReadRequest(ctx, s.authorizer, tenant, "memory://personal", user); err != nil {
		return nil, err
	}
	return s.MemoryStore.PersonalMemories(ctx, tenant, user, limit)
}
func (s securedMemoryStore) ListMemories(ctx context.Context, tenant string, f contracts.MemoryFilter) ([]memory.Memory, error) {
	values, _, err := s.ListMemoriesPage(ctx, tenant, f, "")
	return values, err
}
func (s securedMemoryStore) ListMemoriesPage(ctx context.Context, tenant string, f contracts.MemoryFilter, cursor string) ([]memory.Memory, string, error) {
	binding, err := json.Marshal(f)
	if err != nil {
		return nil, "", err
	}
	if err := memory.AuthorizeReadRequest(ctx, s.authorizer, tenant, "memory://list", string(binding)+cursor); err != nil {
		return nil, "", err
	}
	return listMemoryPage(ctx, s.MemoryStore, tenant, f, cursor)
}
