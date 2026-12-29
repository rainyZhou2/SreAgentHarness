package workapi

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"go-sre-harness/internal/admission"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
)

func (a *API) asyncIntake(r *http.Request, source string) bool {
	if !a.Ingestor.Inbox.AllowsAsync(source) {
		return false
	}
	for _, v := range strings.Split(r.Header.Get("Prefer"), ",") {
		if strings.EqualFold(strings.TrimSpace(v), "respond-async") {
			return true
		}
	}
	return false
}

func intakeFailure(err error) (int, string, string) {
	switch {
	case errors.Is(err, eventing.ErrInvalid):
		return http.StatusBadRequest, "invalid_request", cpkit.Truncate(err.Error(), 300)
	case errors.Is(err, eventing.ErrConflict):
		return http.StatusConflict, "event_conflict", eventing.ErrConflict.Error()
	case errors.Is(err, eventing.ErrOverloaded):
		return http.StatusTooManyRequests, "event_overloaded", eventing.ErrOverloaded.Error()
	case errors.Is(err, admission.ErrUnavailable), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable, "admission_unavailable", "event admission unavailable"
	default:
		return http.StatusServiceUnavailable, "admission_unavailable", "internal error"
	}
}

func writeIntakeFailure(w http.ResponseWriter, err error) {
	status, code, message := intakeFailure(err)
	retry := status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable
	body := map[string]any{"code": code, "error": code, "message": message, "request_id": cpkit.NewID(), "retryable": retry}
	if retry {
		w.Header().Set("Retry-After", "1")
		body["retry_after_ms"] = 1000
		body["message"] = message + ". Retry with the same event id and content."
	}
	writeJSON(w, status, body)
}

func (a *API) replayEvent(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	if a.Ingestor == nil || !a.Ingestor.Inbox.Async {
		writeErr(w, http.StatusNotFound, "disabled", "event replay is disabled")
		return
	}
	rec, err := a.Store.GetEvent(r.Context(), p.Tenant, r.PathValue("id"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if !p.AllowsEvent(rec.Envelope.Source, rec.Envelope.Type, rec.Envelope.SubjectRef) {
		a.outOfScope(w, r, p, "event.replay", "event", rec.InboxID, "event is outside the caller's scope")
		return
	}
	if err = a.Ingestor.Replay(r.Context(), rec); err != nil {
		a.fail(w, r, err)
		return
	}
	a.audit(r.Context(), p, "event.replay", "event", rec.InboxID, "accepted", map[string]any{"previous_attempts": rec.Attempts})
	location := "/api/events/" + rec.InboxID
	w.Header().Set("Location", location)
	writeJSON(w, http.StatusAccepted, map[string]any{"inbox_id": rec.InboxID, "location": location})
}
