package cognitive

import (
	"encoding/json"
	"regexp"
	"strconv"
	"strings"

	"go-sre-harness/internal/domain"
	gw "go-sre-harness/internal/gateway"

	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/untrusted"
)

var (
	obsHeader = regexp.MustCompile(`^\[observation step=(\d+) tool=(\S+) outcome=(\S+) trust=(\S*)[^\n]*\]\n?`)
	evHeader  = regexp.MustCompile(`^\[evidence ref=kv:(\S+)@(\d+) source=(\S*) actor=(\S*) [^\n]*\]\n?`)
)

// ParseRequest reconstructs a ReasoningInput from a rendered request. It is
// the inverse of Assembler.Build for the parts a scripted policy needs, which
// lets deterministic strategies run behind the real gateway path.
func ParseRequest(req gw.Request) ReasoningInput {
	var in ReasoningInput
	for _, m := range req.Messages {
		if m.Role != gw.RoleUser {
			continue
		}
		for _, p := range m.Parts {
			t := p.Text
			switch {
			case strings.HasPrefix(t, "[goal]\n"):
				in.Goal = strings.TrimPrefix(t, "[goal]\n")
			case obsHeader.MatchString(t):
				g := obsHeader.FindStringSubmatch(t)
				seq, _ := strconv.ParseInt(g[1], 10, 64)
				body := t[len(g[0]):]
				if inner, _, ok := untrusted.Unwrap(body); ok {
					body = inner
				}
				o := domain.Observation{StepSeq: seq, Tool: g[2], Outcome: g[3], TrustTag: g[4]}
				body, o.Note = splitObservationNote(body)
				if json.Valid([]byte(body)) {
					o.Content = json.RawMessage(body)
				}
				in.Observations = append(in.Observations, o)
			case evHeader.MatchString(t):
				g := evHeader.FindStringSubmatch(t)
				v, _ := strconv.ParseInt(g[2], 10, 64)
				content := t[len(g[0]):]
				if inner, _, ok := untrusted.Unwrap(content); ok {
					content = inner
				}
				in.Evidence = append(in.Evidence, domain.Evidence{Key: g[1], Version: v, Source: g[3], ActorID: g[4],
					Content: content})
			}
		}
	}
	for _, t := range req.Tools {
		if t.Name != ConclusionTool {
			in.Tools = append(in.Tools, toolsDescriptor(t))
		}
	}
	return in
}

func splitObservationNote(body string) (string, string) {
	if note, ok := strings.CutPrefix(body, "note: "); ok {
		return "", note
	}
	const marker = "\nnote: "
	if i := strings.LastIndex(body, marker); i >= 0 {
		return strings.TrimSpace(body[:i]), body[i+len(marker):]
	}
	return body, ""
}

func toolsDescriptor(t gw.ToolSchema) tools.Descriptor {
	return tools.Descriptor{Name: t.Name, InputSchema: t.InputSchema}
}
