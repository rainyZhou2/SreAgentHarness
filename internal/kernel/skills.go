package kernel

import (
	"context"
	"encoding/json"
	"fmt"

	"go-sre-harness/internal/cognitive"
	"go-sre-harness/internal/domain"
)

const skillPinKey = "context/skill-set"

type skillSet struct {
	RunID  string            `json:"run_id"`
	Skills []cognitive.Skill `json:"skills"`
}

type skillResolver interface {
	ResolveSkills(ctx context.Context, tenant string, tools, texts []string, pinned []cognitive.Skill) ([]cognitive.Skill, error)
}

func (w *Worker) resolveSkills(ctx context.Context, lease domain.Lease, in *cognitive.ReasoningInput, version int64) error {
	texts := []string{in.Goal}
	for _, m := range in.Conversation {
		if m.Role == "user" {
			texts = append(texts, m.Text)
		}
	}
	resolver, ok := w.cfg.Skills.(skillResolver)
	if !ok {
		in.Skills = cognitive.SelectSkills(w.cfg.Skills.Skills(lease.TenantID), texts...)
		return nil
	}
	var pin skillSet
	if version > 0 {
		data, err := w.store.KVDataAt(ctx, domain.KVKey{TenantID: lease.TenantID, Scope: "run", OwnerID: lease.RunID, Name: skillPinKey}, version)
		if err != nil {
			return err
		}
		var ref string
		if err = json.Unmarshal(data, &ref); err != nil {
			return err
		}
		if err = w.get(ctx, lease.TenantID, ref, &pin); err != nil {
			return err
		}
		if pin.RunID != lease.RunID || pin.Skills == nil {
			return fmt.Errorf("invalid skill pin")
		}
	}
	names := make([]string, 0, len(in.Tools))
	for _, tool := range in.Tools {
		names = append(names, tool.Name)
	}
	skills, err := resolver.ResolveSkills(ctx, lease.TenantID, names, texts, pin.Skills)
	if err != nil {
		return fmt.Errorf("resolve skills: %w", err)
	}
	in.Skills, in.PinSkills = skills, version == 0 && len(skills) > 0
	return nil
}
