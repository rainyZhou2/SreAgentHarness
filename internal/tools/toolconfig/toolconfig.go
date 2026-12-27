// Package toolconfig reads an operator-owned JSON
// file (HARNESS_TOOLS_CONFIG). Risk classes, allowlists and trust tiers all
// come from this file, never from the tools themselves.
package toolconfig

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"go-sre-harness/internal/tools/mcpexec"
	"go-sre-harness/internal/tools/remote"
	"go-sre-harness/internal/tools/sretools"
)

type Config struct {
	DemoTools  *bool                      `json:"demo_tools,omitempty"`
	Prometheus *sretools.PrometheusConfig `json:"prometheus,omitempty"`
	Kubernetes *K8s                       `json:"kubernetes,omitempty"`
	MCPServers []mcpexec.ServerConfig     `json:"mcp_servers,omitempty"`
	Remote     []remote.Config            `json:"remote_executors,omitempty"`
}

type K8s struct {
	sretools.KubernetesConfig
	InCluster bool `json:"in_cluster,omitempty"`
}

func Load(path string) (Config, error) {
	var c Config
	if path == "" {
		return c, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return c, fmt.Errorf("tools config %s: %w", path, err)
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		return c, fmt.Errorf("tools config %s: expected a single JSON object", path)
	}
	if c.DemoTools != nil && *c.DemoTools {
		return c, fmt.Errorf("tools config %s: demo_tools has been retired", path)
	}
	return c, nil
}
