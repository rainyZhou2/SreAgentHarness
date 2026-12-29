package loadgen

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"mime"
	"strconv"
	"strings"
)

type event struct {
	Schema    int    `json:"schema_version"`
	MinReader int    `json:"minimum_reader_version"`
	ID        string `json:"event_id"`
	Tenant    string `json:"tenant_id"`
	Work      string `json:"work_id"`
	Seq       int64  `json:"sequence"`
	Ephemeral bool   `json:"ephemeral"`
	Type      string `json:"type"`
}

func (c *client) stream(ctx context.Context, s *Sample) string {
	path := "/api/works/" + c.Work
	var snap struct {
		ID     string `json:"id"`
		Tenant string `json:"tenant_id"`
		Last   int64  `json:"last_event_seq"`
	}
	var failure string
	s.Status, failure = c.exchange(ctx, path, nil, &snap)
	if failure != "" {
		return failure
	}
	if snap.ID != c.Work || snap.Tenant != c.Tenant || snap.Last <= 0 {
		return "wrong_snapshot"
	}
	s.Work = c.Work
	stream, page := sha256.New(), sha256.New()
	for s.Frames < snap.Last {
		if failure = c.segment(ctx, path, s, snap.Last, stream.Write); failure != "" {
			return failure
		}
	}
	for cursor := int64(0); cursor < snap.Last; {
		var p struct {
			Schema int               `json:"schema_version"`
			Items  []json.RawMessage `json:"items"`
			Next   int64             `json:"next_after_seq"`
		}
		n := min(100, snap.Last-cursor)
		if _, failure = c.exchange(ctx, fmt.Sprintf("%s/events?protocol=1&after_seq=%d&limit=%d", path, cursor, n), nil, &p); failure != "" {
			return "page_" + failure
		}
		if p.Schema != 1 || len(p.Items) == 0 || int64(len(p.Items)) > n || p.Next != cursor+int64(len(p.Items)) {
			return "wrong_page"
		}
		for _, raw := range p.Items {
			cursor++
			var buf bytes.Buffer
			if json.Compact(&buf, raw) != nil {
				return "invalid_page"
			}
			page.Write(buf.Bytes())
		}
	}
	if !bytes.Equal(stream.Sum(nil), page.Sum(nil)) {
		return "event_mismatch"
	}
	return ""
}

func (c *client) segment(ctx context.Context, path string, s *Sample, last int64, appendEvent func([]byte) (int, error)) string {
	resp, err := c.request(ctx, path+"/events/stream?protocol=1", nil, s.Frames)
	if err != nil {
		return "transport"
	}
	defer resp.Body.Close()
	typ, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode != 200 || typ != "text/event-stream" {
		return "stream_rejected"
	}
	scan := bufio.NewScanner(resp.Body)
	const maxFrame = 4 << 20
	scan.Buffer(make([]byte, 8192), maxFrame)
	var data bytes.Buffer
	var id string
	for scan.Scan() {
		line := scan.Text()
		switch {
		case strings.HasPrefix(line, "id:"):
			id = strings.TrimSpace(line[3:])
		case strings.HasPrefix(line, "event:") && strings.TrimSpace(line[6:]) == "error":
			return "stream_error"
		case strings.HasPrefix(line, "data:"):
			if data.Len()+len(line) > maxFrame {
				return "oversized_frame"
			}
			data.WriteString(line[5:])
			data.WriteByte('\n')
		case line == "" && data.Len() > 0:
			var ev event
			if json.Unmarshal(data.Bytes(), &ev) != nil || ev.Schema != 1 || ev.MinReader > 1 || ev.Type == "" || ev.ID == "" || ev.Work != c.Work || ev.Tenant != c.Tenant {
				return "invalid_frame"
			}
			if ev.Ephemeral && ev.Seq == 0 {
				data.Reset()
				id = ""
				continue
			}
			if ev.Ephemeral || ev.Seq != s.Frames+1 || id != strconv.FormatInt(ev.Seq, 10) {
				return "sequence_gap"
			}
			var buf bytes.Buffer
			if json.Compact(&buf, data.Bytes()) != nil {
				return "invalid_frame"
			}
			if _, err = appendEvent(buf.Bytes()); err != nil {
				return "digest_failed"
			}
			data.Reset()
			id = ""
			s.Frames++
			if !pause(ctx, c.ReadDelay) {
				return "cancelled"
			}
			if s.Frames == last || c.ReconnectEvery > 0 && s.Frames%c.ReconnectEvery == 0 {
				return ""
			}
		}
	}
	return "stream_interrupted"
}
