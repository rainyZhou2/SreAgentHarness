package app

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRequireSharedArtifactBackend(t *testing.T) {
	for _, tt := range []struct {
		kind, config string
		valid        bool
	}{
		{"", "{}", true}, {"s3", "{}", false}, {"other", "{}", false},
		{"s3", `{"plugins":{"artifact_store":{"name":"s3","config":{"endpoint":"https://example.org","bucket":"evidence"}}}}`, true},
		{"s3", `{"plugins":{"artifact_store":{"name":"memory"}}}`, false},
	} {
		path := filepath.Join(t.TempDir(), "config.json")
		if err := os.WriteFile(path, []byte(tt.config), 0600); err != nil {
			t.Fatal(err)
		}
		_, err := loadConfig(func(k string) string {
			if k == "HARNESS_ARTIFACT_BACKEND" {
				return tt.kind
			}
			return ""
		}, path)
		if (err == nil) != tt.valid {
			t.Errorf("%s %s: %v", tt.kind, tt.config, err)
		}
	}
}
