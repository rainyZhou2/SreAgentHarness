package main

import (
	"os/exec"
	"strings"
	"testing"
)

func TestLocalDependencyBoundary(t *testing.T) {
	out, err := exec.Command("go", "list", "-mod=readonly", "-deps", ".").CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	for _, pkg := range strings.Fields(string(out)) {
		for _, blocked := range []string{"github.com/jackc/pgx", "github.com/nats-io", "go-sre-harness/migrations", "go-sre-harness/internal/store/pg"} {
			if pkg == blocked || strings.HasPrefix(pkg, blocked+"/") {
				t.Errorf("unexpected dependency %s", pkg)
				break
			}
		}
	}
}
