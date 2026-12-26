package domain

import (
	"encoding/json"
	"testing"
)

func TestAmbiguousActionProposal(t *testing.T) {
	for _, s := range []string{
		`{"name":"x","target":"a","Target":"b","args":{}}`,
		`{"name":"x","target":"a","args":{"mode":"active","mode":"idle"}}`,
		`{"name":"x","target":"a","args":{"nested":[{"n":0,"\u006e":2}]}}`,
		`{"name":"x","target":"a","args":{}}{}`,
	} {
		if _, err := ParseActionProposal(json.RawMessage(s)); err == nil {
			t.Errorf("accepted ambiguous proposal %s", s)
		}
	}
	if _, err := ParseActionProposal(json.RawMessage(`{"name":"x","target":"a","args":{"nested":[{"n":"a"},{"n":"b"}]}}`)); err != nil {
		t.Fatal(err)
	}
}
