package modelrunner

import (
	"fmt"
	"strings"
	"testing"
)

func TestInstalledMatchesOneLocalTagOrDigest(t *testing.T) {
	id := "sha256:" + strings.Repeat("c", 64)
	row := fmt.Sprintf(`{"id":%q,"tags":["docker.io/ai/plain:1"]}`, id)
	b := "[" + row + "]"
	for _, tag := range []string{id, "ai/plain:1", "docker.io/ai/plain:1"} {
		got, err := installed(strings.NewReader(b), tag)
		if err != nil || got != id {
			t.Fatal(tag, got, err)
		}
	}
	for _, raw := range []string{b + "{}", b + strings.Repeat(" ", 1<<20), "[" + row + "," + row + "]", strings.Replace(b, id, "invalid", 1), strings.Replace(b, "plain:1", "plain:1B", 1)} {
		if _, err := installed(strings.NewReader(raw), "ai/plain:1"); err == nil {
			t.Fatal("invalid or ambiguous inventory accepted")
		}
	}
	misleading := strings.Replace(b, "docker.io/ai/plain:1", "sha256:"+strings.Repeat("a", 64), 1)
	if _, err := installed(strings.NewReader(misleading), "sha256:"+strings.Repeat("a", 64)); err == nil {
		t.Fatal("digest was matched as an alias")
	}
	if _, err := Transport("docker.sock"); err == nil {
		t.Fatal("invalid socket")
	}
}
