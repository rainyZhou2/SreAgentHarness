package workapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/eventing"
)

type batchItem struct {
	Event     string     `json:"event_id"`
	Status    int        `json:"status"`
	Inbox     string     `json:"inbox_id,omitempty"`
	State     string     `json:"state,omitempty"`
	Received  *time.Time `json:"received_at,omitempty"`
	Duplicate bool       `json:"duplicate,omitempty"`
	Code      string     `json:"code,omitempty"`
}

func (a *API) ingestBatch(w http.ResponseWriter, r *http.Request, p auth.Principal, body []byte) {
	dec := json.NewDecoder(bytes.NewReader(body))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('[') {
		writeErr(w, 400, "invalid_json", "expected an array of events")
		return
	}
	var events []eventing.Envelope
	for dec.More() {
		if len(events) == eventing.MaxBatch {
			writeErr(w, 413, "too_large", "too many events")
			return
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			writeErr(w, 400, "invalid_json", "invalid event")
			return
		}
		e, ok := decodeIngest(w, raw)
		if !ok {
			return
		}
		if len(events) > 0 && e.Source != events[0].Source {
			writeErr(w, 400, "invalid_json", "expected events from one source")
			return
		}
		e.TenantID = p.Tenant
		events = append(events, e)
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim(']') || dec.Decode(new(json.RawMessage)) != io.EOF || len(events) == 0 {
		writeErr(w, 400, "invalid_json", "expected one nonempty event array")
		return
	}
	source := events[0].Source
	if !a.verifySource(w, r, p, source, body) {
		return
	}
	for _, e := range events {
		if !a.allowIngest(w, r, p, e) {
			return
		}
	}
	if !a.asyncIntake(r, source) {
		writeErr(w, 400, "async_required", "batch intake requires enabled asynchronous admission")
		return
	}
	items, err := a.Ingestor.AcceptBatch(r.Context(), events)
	if err != nil {
		writeIntakeFailure(w, err)
		return
	}
	w.Header().Set("Preference-Applied", "respond-async")
	out := make([]batchItem, len(items))
	status := http.StatusOK
	for i, it := range items {
		row := batchItem{Event: events[i].ID, Status: http.StatusOK}
		if it.Err != nil {
			row.Status, row.Code, _ = intakeFailure(it.Err)
			status = http.StatusMultiStatus
			if row.Status == 429 || row.Status == 503 {
				w.Header().Set("Retry-After", "1")
			}
		} else {
			row.Inbox, row.State, row.Duplicate, row.Received = it.Record.InboxID, it.Record.State, !it.Created, &it.Record.ReceivedAt
			if it.Created {
				row.Status = http.StatusAccepted
				if status == http.StatusOK {
					status = http.StatusAccepted
				}
			}
		}
		out[i] = row
	}
	writeJSON(w, status, map[string]any{"items": out})
}

func (a *API) eventReceipts(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	raw := r.URL.Query()["ids"]
	if len(raw) != 1 || len(raw[0]) > eventing.MaxBatch*37 {
		writeErr(w, 400, "invalid_request", "invalid inbox IDs")
		return
	}
	ids := strings.Split(raw[0], ",")
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	receipts, err := a.Store.EventReceipts(ctx, p.Tenant, ids)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	items := make([]map[string]any, 0, len(receipts))
	for _, row := range receipts {
		if !p.AllowsEvent(row.Source, row.Type, row.Subject) {
			a.outOfScope(w, r, p, "event.read", "event", row.InboxID, "event is outside the caller's scope")
			return
		}
		items = append(items, map[string]any{"inbox_id": row.InboxID, "state": row.State, "work_id": row.WorkID, "decision": row.Decision,
			"envelope": map[string]string{"tenant_id": p.Tenant, "event_id": row.EventID, "source": row.Source}})
	}
	writeJSON(w, 200, map[string]any{"items": items})
}
