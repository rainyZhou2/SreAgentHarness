package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
	"unicode/utf8"
)

var ErrInvalidDecision = errors.New("invalid model decision")

// DecodeDecision accepts a single flat decision. Callers validate the business
// constraints on the decoded fields before dispatching any effects.
func DecodeDecision[T any](res Response) (T, error) {
	var zero T
	if res.FinishReason != "end_turn" || len(res.ToolCalls) != 0 || len(res.Text) > 16<<10 || !utf8.ValidString(res.Text) {
		return zero, ErrInvalidDecision
	}
	text := strings.TrimSpace(res.Text)
	if strings.HasPrefix(text, "```json") && strings.HasSuffix(text, "```") {
		text = strings.TrimSuffix(strings.TrimPrefix(text, "```json"), "```")
	}
	d := json.NewDecoder(strings.NewReader(text))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return zero, ErrInvalidDecision
	}
	seen := map[string]bool{}
	for d.More() {
		tok, err := d.Token()
		key, ok := tok.(string)
		if err != nil || !ok || key == "" {
			return zero, ErrInvalidDecision
		}
		key = strings.ToLower(key)
		if seen[key] {
			return zero, ErrInvalidDecision
		}
		seen[key] = true
		value, err := d.Token()
		if _, nested := value.(json.Delim); err != nil || value == nil || nested {
			return zero, ErrInvalidDecision
		}
	}
	if len(seen) == 0 {
		return zero, ErrInvalidDecision
	}
	var out T
	d = json.NewDecoder(strings.NewReader(text))
	d.DisallowUnknownFields()
	if d.Decode(&out) != nil || d.Decode(new(json.RawMessage)) != io.EOF {
		return zero, ErrInvalidDecision
	}
	return out, nil
}
