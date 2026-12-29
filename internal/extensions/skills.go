package extensions

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/cognitive"
)

type skillStore interface {
	SkillRecords(ctx context.Context, tenant string, names []string) ([]Record, error)
}

func (s *SkillSpec) validateManifest(name string) error {
	if s.ID != "" && s.ID != name {
		return fmt.Errorf("skill id must match its registered name")
	}
	if len(s.Version) > 64 || len(s.TestSuite) > 256 || len(s.ModelCompat) > 32 || len(s.ToolRefs) > 64 || len(s.RevokedDigests) > 128 {
		return fmt.Errorf("skill manifest too large")
	}
	if s.Risk != "" && s.Risk != "R0" && s.Risk != "R1" && s.Risk != "R2" && s.Risk != "R3" {
		return fmt.Errorf("invalid skill risk")
	}
	for _, items := range [][]string{s.ModelCompat, s.ToolRefs, s.RevokedDigests} {
		seen := map[string]bool{}
		for _, v := range items {
			if v == "" || strings.TrimSpace(v) != v || len(v) > 256 || strings.Contains(v, "*") || seen[v] {
				return fmt.Errorf("invalid or duplicate skill reference")
			}
			seen[v] = true
		}
	}
	s.ID = name
	claimed := s.Digest
	s.Digest = ""
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	s.Digest = artifact.Hash(raw)
	if claimed != "" && claimed != s.Digest {
		return fmt.Errorf("skill digest mismatch")
	}
	return nil
}

func (s SkillSpec) skill(rec Record) cognitive.Skill {
	return cognitive.Skill{TenantID: rec.TenantID, Name: rec.Name, Version: s.Version, Revision: rec.Version, Description: s.Description, Instructions: s.Instructions,
		Manual: s.Mode == "manual", Auto: s.Mode == "auto", ModelCompat: s.ModelCompat, ToolRefs: s.ToolRefs, Digest: s.Digest, Risk: s.Risk, TestSuite: s.TestSuite}
}

func SkillMetadata(rec Record) (Record, error) {
	var spec SkillSpec
	if err := json.Unmarshal(rec.Spec, &spec); err != nil {
		return Record{}, err
	}
	spec.Instructions = ""
	data, err := json.Marshal(spec)
	rec.Spec = data
	return rec, err
}

// ResolveSkills rechecks the authoritative directory on every use. Old bodies
// survive an upgrade only through a tenant- and run-bound pin.
func (r *Runtime) ResolveSkills(ctx context.Context, tenant string, tools []string, texts []string, pinned []cognitive.Skill) ([]cognitive.Skill, error) {
	store, ok := r.Store.(skillStore)
	if !ok || tenant == "" {
		return nil, fmt.Errorf("skill directory unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := store.SkillRecords(ctx, tenant, nil)
	if err != nil {
		return nil, err
	}
	active := map[string]SkillSpec{}
	revisions := map[string]int64{}
	directory := make([]cognitive.Skill, 0, len(rows))
	for _, rec := range rows {
		if rec.TenantID != tenant || rec.Kind != KindSkill || !rec.Enabled {
			continue
		}
		var s SkillSpec
		if err := json.Unmarshal(rec.Spec, &s); err != nil {
			return nil, err
		}
		active[rec.Name] = s
		revisions[rec.Name] = rec.Version
		directory = append(directory, s.skill(rec))
	}
	if pinned != nil {
		directory = pinned
	}
	selected := cognitive.SelectSkills(directory, texts...)
	names := []string{}
	wanted := map[string]cognitive.Skill{}
	for _, sk := range selected {
		s, ok := active[sk.Name]
		if !ok || sk.TenantID != tenant || sk.Revision > revisions[sk.Name] || (sk.Revision == revisions[sk.Name] && s.Digest != "" && s.Digest != sk.Digest) || slices.Contains(s.RevokedDigests, sk.Digest) {
			continue
		}
		if slices.ContainsFunc(sk.ToolRefs, func(ref string) bool { return !slices.Contains(tools, ref) }) {
			continue
		}
		names = append(names, sk.Name)
		wanted[sk.Name] = sk
		if len(names) >= 64 {
			break
		}
	}
	if len(names) == 0 {
		return []cognitive.Skill{}, nil
	}
	if pinned == nil {
		loaded, err := store.SkillRecords(ctx, tenant, names)
		if err != nil {
			return nil, err
		}
		for _, rec := range loaded {
			old, ok := wanted[rec.Name]
			if !ok || rec.TenantID != tenant || rec.Kind != KindSkill || !rec.Enabled || old.Revision != rec.Version {
				return nil, fmt.Errorf("skill directory changed during load")
			}
			var s SkillSpec
			if err := json.Unmarshal(rec.Spec, &s); err != nil {
				return nil, err
			}
			if err := s.validateManifest(rec.Name); err != nil {
				return nil, err
			}
			if old.Digest != "" && old.Digest != s.Digest {
				return nil, fmt.Errorf("skill content changed during load")
			}
			wanted[rec.Name] = s.skill(rec)
		}
	}
	out := make([]cognitive.Skill, 0, len(names))
	for _, name := range names {
		sk := wanted[name]
		if sk.Instructions == "" {
			return nil, fmt.Errorf("skill %q missing body", name)
		}
		if !slices.Contains(active[name].RevokedDigests, sk.Digest) {
			out = append(out, sk)
		}
	}
	return out, nil
}
