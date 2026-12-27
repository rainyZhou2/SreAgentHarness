package app

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/notify"
	"go-sre-harness/internal/plugin"
	_ "go-sre-harness/plugins/all"
)

func TestWorkExtensionToolsAcrossRoles(t *testing.T) {
	pool := singleWriterPool(t)
	broker := fmt.Sprintf("role-test-%d", appPluginKindID.Add(1))
	plugin.Register(plugin.Broker, plugin.StaticDefinition(broker, "v1.0.0", "", nil,
		func(context.Context, *plugin.Host, plugin.Config) (plugin.MessageBroker, error) {
			return notify.NewLocal(1), nil
		}))
	const config = `plugins:
  telemetry: []
  broker: %s
  profile_source:
    name: builtin
    config: {spec: {strategy: llm, tools: [k8s.config_options]}}
  work_extension:
    - name: sre
      config:
        tenant: %s
        kubernetes:
          url: https://kube.invalid
          namespaces: [shop]
          config_transitions:
            - {target: "configmap://shop/routes", key: region, from: east, to: west}
`
	buildRole := func(t *testing.T, role, extra string) (*App, string, error) {
		t.Helper()
		dir, tenant := t.TempDir(), cpkit.NewID()
		path := filepath.Join(dir, "harness.yaml")
		if err := os.WriteFile(path, []byte(fmt.Sprintf(config, broker, tenant)+extra), 0600); err != nil {
			t.Fatal(err)
		}
		env := map[string]string{"HARNESS_CONFIG": path, "HARNESS_ARTIFACT_DIR": dir,
			"HARNESS_DEFAULT_TENANT": tenant, "HARNESS_ACTIONS_ENABLED": "false"}
		var logs bytes.Buffer
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		a, err := Build(ctx, role, func(k string) string { return env[k] }, pool, slog.New(slog.NewTextHandler(&logs, nil)))
		if a != nil {
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := a.Host.Close(ctx); err != nil {
					t.Error(err)
				}
			})
		}
		return a, logs.String(), err
	}
	for _, role := range []string{"worker", "all", "api", "scheduler"} {
		t.Run(role, func(t *testing.T) {
			a, logs, err := buildRole(t, role, "")
			if err != nil {
				t.Fatal(err)
			}
			if tool, ok := a.Host.Tools.Lookup("k8s.config_options"); !ok || tool.Descriptor().Risk != domain.RiskR0 {
				t.Fatal("missing read-only work extension tool")
			}
			if _, ok := a.Host.Tools.Lookup("config.transition"); ok {
				t.Fatal("action exposed as a tool")
			}
			instances := 0
			for _, active := range a.Host.Active() {
				if active.Kind == "work_extension" && active.Name == "sre" {
					instances++
				}
			}
			if instances != 1 {
				t.Fatalf("expected one sre extension, got %d", instances)
			}
			if role == "worker" {
				if a.worker == nil || a.work != nil || a.Handler != nil {
					t.Fatal("standalone worker role boundaries violated")
				}
				if strings.Contains(logs, "profile references a tool no tool plugin provides") {
					t.Fatal("profile checked before worker tools were registered")
				}
			}
		})
	}
	t.Run("worker rejects duplicate tool providers", func(t *testing.T) {
		_, _, err := buildRole(t, "worker", `    - name: sre
      instance: second
      config:
        kubernetes: {url: https://other.invalid, namespaces: [shop]}
`)
		if err == nil || !strings.Contains(err.Error(), "already registered") {
			t.Fatalf("expected duplicate tool error before startup, got %v", err)
		}
	})
}
