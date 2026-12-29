package billing

import (
	"bytes"
	"crypto/ed25519"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	MaxBytes   = 1 << 20
	MaxEntries = 500
	heading    = "format,tenant_id,provider_id,attempt_id,request_digest,provider_request_id,price_rev,revision,currency,status,actual_micros"
)

type Statement struct {
	tenant, provider string
	rows             []charge
}

type charge struct {
	attempt, digest, receipt, price string
	revision                        int
	micros                          int64
}

func identifier(id string) bool {
	return id != "" && len(id) <= 256 && utf8.ValidString(id) && strings.TrimSpace(id) == id && strings.IndexFunc(id, unicode.IsControl) < 0
}

func parse(row []string, tenant, provider string) (charge, bool) {
	id, err := uuid.Parse(row[3])
	if err != nil || id == uuid.Nil || id.String() != row[3] || row[0] != "harness-billing-v1" || row[1] != tenant || row[2] != provider || row[8] != "USD" || row[9] != "CONFIRMED" {
		return charge{}, false
	}
	c := charge{attempt: row[3], digest: row[4], receipt: row[5], price: row[6]}
	if len(c.digest) != 64 || !identifier(c.receipt) || !identifier(c.price) || strings.EqualFold(c.price, "unknown") || strings.EqualFold(c.price, "self-hosted") {
		return charge{}, false
	}
	if _, err := hex.DecodeString(c.digest); err != nil || c.digest != strings.ToLower(c.digest) {
		return charge{}, false
	}
	rev, err := strconv.ParseInt(row[7], 10, 32)
	if err != nil || rev < 2 || strconv.FormatInt(rev, 10) != row[7] {
		return charge{}, false
	}
	c.revision = int(rev)
	c.micros, err = strconv.ParseInt(row[10], 10, 64)
	return c, err == nil && c.micros > 0 && row[10] == strconv.FormatInt(c.micros, 10)
}

func Verify(body, signature []byte, key ed25519.PublicKey, tenant, provider string) (Statement, error) {
	if !identifier(tenant) || !identifier(provider) || len(body) > MaxBytes || len(key) != ed25519.PublicKeySize || !ed25519.Verify(key, body, signature) {
		return Statement{}, errors.New("invalid billing scope, size or signature")
	}
	r := csv.NewReader(bytes.NewReader(body))
	r.FieldsPerRecord = 11
	row, err := r.Read()
	if err != nil || strings.Join(row, ",") != heading {
		return Statement{}, errors.New("invalid billing header")
	}
	s := Statement{tenant: tenant, provider: provider}
	attempts, receipts := map[string]bool{}, map[string]bool{}
	for {
		row, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || len(s.rows) >= MaxEntries {
			return Statement{}, errors.New("invalid billing CSV or row limit exceeded")
		}
		c, ok := parse(row, tenant, provider)
		if !ok || attempts[c.attempt] || receipts[c.receipt] {
			return Statement{}, fmt.Errorf("invalid or duplicate billing entry %d", len(s.rows)+1)
		}
		s.rows = append(s.rows, c)
		attempts[c.attempt], receipts[c.receipt] = true, true
	}
	if len(s.rows) == 0 {
		return Statement{}, errors.New("empty billing statement")
	}
	return s, nil
}
