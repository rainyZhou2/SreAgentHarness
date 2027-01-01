package cpsql

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
)

func TestInboxCompressionPreservesEvidenceAndQuota(t *testing.T) {
	runStoreContract(t, true, func(t *testing.T, s *Store) {
		ctx, tn := t.Context(), tenant()
		e := inboxInput(t, tn, "long", t0)
		e.Payload = json.RawMessage(`{ "id":9007199254740993, "message":"` + strings.Repeat("a", 1400) + `" }`)
		if err := e.Normalize(t0); err != nil {
			t.Fatal(err)
		}
		opt := EventAdmission{CompressPayload: true, Tenant: eventing.IntakeLimits{BytesPerSecond: 1200}}
		if _, _, err := s.AdmitEvent(ctx, e, t0, opt); !errors.Is(err, eventing.ErrOverloaded) {
			t.Fatalf("compressed size bypassed quota: %v", err)
		}
		opt.Tenant = eventing.IntakeLimits{}
		got, created, err := s.AdmitEvent(ctx, e, t0, opt)
		if err != nil || !created {
			t.Fatal(created, err)
		}
		if s.d != Postgres {
			return
		}
		var size int
		var inline bool
		if err := s.db.QueryRowContext(ctx, "SELECT octet_length(payload_snappy), envelope->'payload' IS NOT NULL FROM event_inbox WHERE id=$1", got.InboxID).Scan(&size, &inline); err != nil || size <= 0 || size >= 512 || inline {
			t.Fatal(size, inline, err)
		}
		check := func(r eventing.Record, err error) {
			t.Helper()
			if err != nil || r.Envelope.PayloadHash != e.PayloadHash || !bytes.Equal(r.Envelope.Payload, e.Payload) {
				t.Fatalf("payload not restored: %v", err)
			}
		}
		check(got, nil)
		check(s.GetEvent(ctx, tn, got.InboxID))
		retry, created, err := s.InsertEvent(ctx, e, t0)
		if created {
			t.Fatal("duplicate insert")
		}
		check(retry, err)
		claims, err := s.ClaimEvents(ctx, "worker", time.Minute, 0, 1)
		if err != nil || len(claims) != 1 {
			t.Fatal(len(claims), err)
		}
		check(claims[0], nil)
		if _, err = s.db.ExecContext(ctx, "UPDATE event_inbox SET processing_state='IGNORED',lease_owner=NULL,lease_until=NULL WHERE id=$1", got.InboxID); err != nil {
			t.Fatal(err)
		}
		res, err := s.PurgeEvents(ctx, t0.Add(time.Hour), InboxRetention{Payload: time.Minute})
		if err != nil || res.PayloadsStripped != 1 {
			t.Fatal(res, err)
		}
		purged, created, err := s.InsertEvent(ctx, e, t0)
		if err != nil || created || len(purged.Envelope.Payload) != 0 || purged.PurgedAt == nil || purged.Envelope.PayloadHash != e.PayloadHash {
			t.Fatal("purged payload returned", created, err)
		}
	})
}

func TestPackedPayloadRejectsInvalidEvidence(t *testing.T) {
	e := eventing.Envelope{Payload: json.RawMessage(`"` + strings.Repeat("a", 1000) + `"`)}
	e.PayloadHash = cpkit.HashBytes(e.Payload)
	packed := packPayload(e)
	if len(packed) == 0 {
		t.Fatal("expected compressed payload")
	}
	for _, input := range [][]byte{packed[:3], binary.AppendUvarint(nil, eventing.MaxPayloadBytes+1), packed} {
		invalid := eventing.Envelope{PayloadHash: "different"}
		if err := unpackPayload(&invalid, input); err == nil || len(invalid.Payload) > 0 {
			t.Fatal("accepted invalid payload")
		}
	}
	if err := unpackPayload(&e, packed); err == nil {
		t.Fatal("two payload representations accepted")
	}
	if packPayload(eventing.Envelope{Payload: json.RawMessage(`{}`)}) != nil {
		t.Fatal("packed small payload")
	}
}
