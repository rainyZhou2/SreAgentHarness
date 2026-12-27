package eventing

import (
	"bytes"
	"encoding/json"
	"io"
)

// Upcast is for restoring stored events, including pre-versioned inbox records.
func Upcast(raw []byte) (Envelope, error) {
	var probe struct {
		V int `json:"schema_version"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return Envelope{}, invalid("body is not a JSON object")
	}
	switch probe.V {
	case 0, StoredSchemaVersion:
		var e Envelope
		if err := decodeStrict(raw, &e); err != nil {
			return Envelope{}, err
		}
		e.SchemaVersion = StoredSchemaVersion
		return e, nil
	case WireSchemaVersion:
		return DecodeWire(raw)
	default:
		return Envelope{}, invalid("unsupported schema_version %d", probe.V)
	}
}

func decodeStrict(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return invalid("%v", err)
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		return invalid("expected one event object")
	}
	return nil
}
