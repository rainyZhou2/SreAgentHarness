package eventing

import (
	"errors"
	"net/http"
	"testing"
)

func TestSourcePolicyRequireSigned(t *testing.T) {
	pol := SourcePolicy{RequireSigned: true}
	err := pol.Verify("t1", http.Header{}, []byte(`{}`))
	if !errors.Is(err, ErrUnattested) {
		t.Fatalf("expected ErrUnattested when RequireSigned without SecretEnv, got %v", err)
	}
}
