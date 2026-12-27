package localapp

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"

	"go-sre-harness/internal/envctx"
	"go-sre-harness/internal/localdb"
	"go-sre-harness/internal/plugin"
	"go-sre-harness/internal/policy"
	securitywire "go-sre-harness/internal/security/wire"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/trigger"
	"go-sre-harness/internal/workengine"
)

// LocalFile is the optional desktop configuration
// (HARNESS_LOCAL_CONFIG, default <data dir>/harness.local.json). Every
// section is optional; an absent file keeps the built-in defaults.
type LocalFile struct {
	ActiveRunLimit         int   `json:"active_run_limit,omitempty"`
	DatabaseMaxBytes       int64 `json:"database_max_bytes,omitempty"`
	MinFreeBytes           int64 `json:"min_free_bytes,omitempty"`
	EventArchiveDays       int   `json:"event_archive_days,omitempty"`
	ReplayRetentionDays    int   `json:"replay_retention_days,omitempty"`
	ReasoningRetentionDays int   `json:"reasoning_retention_days,omitempty"`

	ArtifactMaxBytes int64 `json:"artifact_max_bytes,omitempty"`
	// Policy replaces the default risk-class policy with rules. The
	// framework floor (R2 approval, R3 deny) always applies.
	Policy   *policy.RuleConfig  `json:"policy,omitempty"`
	Security securitywire.Config `json:"security,omitempty"`
	// Triggers turn local webhooks and schedules into Work events. Local triggers
	// always run in the local tenant.
	Triggers []trigger.Config `json:"triggers,omitempty"`
	// ContextProviders contribute environment facts pinned per run.
	ContextProviders []envctx.Config `json:"context_providers,omitempty"`
	// ToolOverlays attach labels, lifecycle, time arguments and offload
	// size to tools by name.
	ToolOverlays map[string]tools.Overlay `json:"tool_overlays,omitempty"`
	// OutputOffloadBytes overrides the size above which tool results are
	// offloaded (0 = default, negative = never offload).
	OutputOffloadBytes int `json:"output_offload_bytes,omitempty"`
	// Planner patterns override the router defaults; ["none"] disables a
	// list.
	PlannerReactPatterns []string `json:"planner_react_patterns,omitempty"`
	PlannerFlowPatterns  []string `json:"planner_flow_patterns,omitempty"`
	// Work configures control plane templates and correlation rules.
	Work workengine.Config `json:"work,omitempty"`
	// WorkExtensions enables compiled-in work_extension plugins (action
	// executors, metric sources, simulators).
	WorkExtensions plugin.Specs `json:"work_extensions,omitempty"`
}

// loadLocalFile reads the configuration. A missing default file is not an
// error; a missing explicit file is.
func loadLocalFile(path string, explicit bool) (LocalFile, error) {
	var f LocalFile
	if path == "" {
		return f, nil
	}
	b, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) && !explicit {
			return f, nil
		}
		return f, fmt.Errorf("local config %s: %w", path, err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return f, fmt.Errorf("local config %s: %w", path, err)
	}
	if f.ActiveRunLimit < 0 || f.DatabaseMaxBytes < 0 || f.MinFreeBytes < 0 {
		return f, fmt.Errorf("local config: storage limits must not be negative")
	}
	if f.EventArchiveDays < 0 || f.EventArchiveDays > 36500 || f.ReplayRetentionDays < 0 || f.ReplayRetentionDays > 36500 || f.ReasoningRetentionDays < 0 || f.ReasoningRetentionDays > 36500 {
		return f, fmt.Errorf("local config: retention must be between 0 and 36500 days")
	}
	if f.ArtifactMaxBytes < 0 {
		return f, fmt.Errorf("local config: artifact_max_bytes must not be negative")
	}
	for i := range f.Triggers {
		// The desktop runtime has one tenant; a trigger cannot name another.
		if f.Triggers[i].Tenant != "" && f.Triggers[i].Tenant != tenant {
			return f, fmt.Errorf("local config: trigger %q: tenant must be %q or empty", f.Triggers[i].Name, tenant)
		}
		if f.Triggers[i].Schedule != nil {
			f.Triggers[i].Tenant = tenant
		}
	}
	names := make([]string, 0, len(f.ToolOverlays))
	for n := range f.ToolOverlays {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if err := f.ToolOverlays[n].Validate(n); err != nil {
			return f, fmt.Errorf("local config: %w", err)
		}
	}
	return f, nil
}

func kernelPath(dir string) string {
	if path := os.Getenv("HARNESS_LOCAL_DB"); path != "" {
		return path
	}
	return filepath.Join(dir, "harness.db")
}

func (f LocalFile) limits() localdb.Limits {
	return localdb.Limits{MaxBytes: f.DatabaseMaxBytes, MinFreeBytes: f.MinFreeBytes}
}

func runtimeFile(dataDir, custom string) (LocalFile, error) {
	if custom == "" {
		custom = os.Getenv("HARNESS_LOCAL_CONFIG")
	}
	if custom != "" {
		return loadLocalFile(custom, true)
	}
	if dataDir == "" {
		return LocalFile{}, nil
	}
	return loadLocalFile(filepath.Join(dataDir, "harness.local.json"), false)
}
