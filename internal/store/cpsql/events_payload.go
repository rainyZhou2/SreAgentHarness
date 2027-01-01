package cpsql

import (
	"encoding/json"
	"errors"

	"github.com/klauspost/compress/snappy"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
)

func packPayload(e eventing.Envelope) []byte {
	if len(e.Payload) < 512 || len(e.Payload) > eventing.MaxPayloadBytes || e.PayloadRef != "" || e.PayloadStored || e.PayloadHash != cpkit.HashBytes(e.Payload) {
		return nil
	}
	packed := snappy.Encode(nil, e.Payload)
	if len(packed) > len(e.Payload)*3/4 {
		return nil
	}
	return packed
}

func unpackPayload(e *eventing.Envelope, packed []byte) error {
	n, err := snappy.DecodedLen(packed)
	if err != nil || n < 1 || n > eventing.MaxPayloadBytes || len(e.Payload) != 0 || e.PayloadStored || e.PayloadRef != "" {
		return errors.New("invalid inbox payload encoding or size")
	}
	raw, err := snappy.Decode(nil, packed)
	if err != nil || !json.Valid(raw) || cpkit.HashBytes(raw) != e.PayloadHash {
		return errors.New("inbox payload integrity check failed")
	}
	e.Payload = raw
	return nil
}
