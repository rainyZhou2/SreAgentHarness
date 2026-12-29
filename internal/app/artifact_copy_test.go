package app

import (
	"bytes"
	"strings"
	"testing"

	"go-sre-harness/internal/artifact"
)

func TestArtifactCopyRequiresDigestAndPrivateCredentials(t *testing.T) {
	for _, m := range []string{`{}`, `{"tenant":"a","refs":["s3://a/result/h"],"extra":true}`} {
		if _, err := readCopyManifest(strings.NewReader(m), "sha256:"+strings.Repeat("0", 64)); err == nil {
			t.Fatal("unbound snapshot")
		}
	}
	data := []byte(`{"tenant":"a","refs":["s3://a/trace/abc"]}`)
	snapshot, err := readCopyManifest(bytes.NewReader(data), artifact.Hash(data))
	if err != nil || snapshot.Tenant != "a" || len(snapshot.Refs) != 1 {
		t.Fatal(snapshot, err)
	}
	for _, endpoint := range []string{"http://s3.example.org", "https://x:y@example.org", "https://example.org?auth=x"} {
		if _, err := copyStore(endpoint, "data", "region", "SOURCE"); err == nil {
			t.Fatalf("accepted unsafe endpoint %s", endpoint)
		}
	}
}

func TestArtifactCopyRefusesSelfBackup(t *testing.T) {
	for _, role := range []string{"SOURCE", "DESTINATION"} {
		key := "HARNESS_ARTIFACT_" + role + "_"
		t.Setenv(key+"ENDPOINT", "https://127.0.0.1:1/")
		t.Setenv(key+"BUCKET", "same")
		t.Setenv(key+"PREFIX", "test")
	}
	data := []byte(`{"tenant":"a","refs":["s3://a/trace/` + strings.Repeat("a", 64) + `"]}`)
	var out, diag bytes.Buffer
	code := runArtifactCopy(t.Context(), []string{"-digest", artifact.Hash(data)}, bytes.NewReader(data), &out, &diag)
	if code != 2 || out.Len() != 0 || !strings.Contains(diag.String(), "distinct") {
		t.Fatalf("code=%d out=%s err=%s", code, out.String(), diag.String())
	}
}
