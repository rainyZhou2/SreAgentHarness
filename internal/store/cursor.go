package store

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"time"
)

const pageTimestamp = "2006-01-02T15:04:05.999999999"

type PageCursor struct {
	Seq   int64
	Key   string
	ID    string
	Scope [32]byte
	At    time.Time `json:"-"`
}

func ParsePageCursor(raw string, timeline bool, filters ...any) (PageCursor, error) {
	data, err := json.Marshal(filters)
	if err != nil {
		return PageCursor{}, err
	}
	scope := sha256.Sum256(data)
	if raw == "" {
		return PageCursor{Scope: scope}, nil
	}
	var c PageCursor
	if len(raw) > 2048 || !strings.HasPrefix(raw, "v1.") {
		return c, ErrPageCursor
	}
	data, err = base64.RawURLEncoding.Strict().DecodeString(raw[3:])
	if err != nil || json.Unmarshal(data, &c) != nil || c.Scope != scope || c.ID == "" {
		return c, ErrPageCursor
	}
	if c.Seq > 0 && c.Key == "" && timeline {
		return c, nil
	}
	c.At, err = time.Parse(pageTimestamp, c.Key)
	if err != nil || c.Seq != 0 || timeline {
		return c, ErrPageCursor
	}
	return c, nil
}

func (c PageCursor) Next(at time.Time, id string) string {
	c.Key = at.UTC().Format(pageTimestamp)
	return c.Encode(id)
}

func (c PageCursor) Encode(id string) string {
	c.ID = id
	data, _ := json.Marshal(c)
	return "v1." + base64.RawURLEncoding.EncodeToString(data)
}
