package pg

import (
	"slices"
	"testing"

	"github.com/google/uuid"
	"go-sre-harness/internal/memory"
)

func TestVectorCandidateOutsideFullTextWindowPG(t *testing.T) {
	admin, _, _ := pgTestStores(t)
	tenant := "channel-" + uuid.NewString()
	ctx := memory.WithAccessContext(t.Context(), memory.AccessContext{TenantID: tenant, Subjects: []string{"role:admin"}})
	embed := memory.HashingEmbedder{Dims: 32}
	target, _, err := admin.CreateMemory(ctx, memory.NewMemory{TenantID: tenant, Scope: "organization", Subject: "previous", Type: "semantic", Status: "VERIFIED", Title: "积压", Content: "历史故障", ContentHash: uuid.NewString(), CreatedBy: "test", Trust: "T2", Sensitivity: "internal", Embedding: embed.Embed("overload"), EmbeddingDescriptor: embed.Descriptor()})
	if err != nil {
		t.Fatal(err)
	}
	_, err = admin.pool.Exec(ctx, `INSERT INTO agent_memories(id,tenant_id,scope,scope_id,memory_type,status,subject,title,content_text,content_ref,content_hash,trust,sensitivity,created_by)
  SELECT gen_random_uuid(),$1,'organization','','semantic','VERIFIED','case'||i,'overload','overload','ref','hash'||i,'T2','internal','test' FROM generate_series(1,501) AS i`, tenant)
	if err != nil {
		t.Fatal(err)
	}
	retriever := memory.Retriever{Store: admin, Embedder: embed}
	got, err := retriever.Search(ctx, tenant, "", "overload", nil, 8)
	if err != nil || !slices.Contains(got.Branches[target.ID], "vector") {
		t.Fatalf("vector not independently retrieved: %v (%v candidates) %v", got.Branches[target.ID], got.Candidates, err)
	}
}
