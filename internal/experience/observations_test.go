package experience

import (
	"context"
	"encoding/json"
	"testing"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/domain"
)

type steps []domain.Step

func (s steps) ListSteps(context.Context, string, string) ([]domain.Step, error) { return s, nil }

func TestObservationIntegrity(t *testing.T) {
	ctx := t.Context()
	store := artifact.NewMemory()
	content := []byte(`{"service":"service://p/one","state":{"queue_depth":20},"plans":[{"action":"scale","target":"deployment://p/g","args":{"token":"omit"},"replicas":4}]}`)
	ref, digest, err := store.Put(ctx, "t", "tool", content)
	if err != nil {
		t.Fatal(err)
	}
	obs := domain.Observation{Tool: "inference.diagnose", Outcome: "ok", Artifact: &domain.ObservationArtifact{Bytes: len(content), Hash: digest, Handle: ref}}
	raw, _ := json.Marshal(map[string]any{"observations": []domain.Observation{obs}})
	id, hash, err := store.Put(ctx, "t", "observation", raw)
	if err != nil {
		t.Fatal(err)
	}
	r := Reader{Steps: steps{{TenantID: "t", RunID: "run", Kind: domain.StepTool, Status: domain.StepSucceeded, OutputRef: &id, OutputHash: &hash}}, Artifacts: store}
	out, partial, err := r.Read(ctx, "t", "run")
	if err != nil || partial || len(out) != 1 || out[0].State["queue_depth"] != 20 || out[0].Plans[0].Args != nil || out[0].Plans[0].Replicas != 4 {
		t.Fatal(out, partial, err)
	}
	hash = "bad"
	if out, partial, err = r.Read(ctx, "t", "run"); !partial || len(out) != 0 || err != nil {
		t.Fatal("corrupt observation accepted")
	}
}
