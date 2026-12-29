package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"go-sre-harness/internal/api/inspection"
	"go-sre-harness/internal/domain"
)

func (s *Server) inspectRun(w http.ResponseWriter, r *http.Request) {
	id, ok := ident(w, r)
	if !ok {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	q := r.URL.Query()
	for _, items := range q {
		if len(items) != 1 {
			writeErr(w, http.StatusBadRequest, "invalid_binding", "duplicate inspection parameter")
			return
		}
	}
	gen, err := strconv.Atoi(q.Get("generation"))
	owner := domain.WorkRunOwner{WorkID: q.Get("work_id"), Generation: gen, StageID: q.Get("stage_id")}
	if err != nil || gen < 1 || len(owner.WorkID) == 0 || len(owner.WorkID) > 128 || len(owner.StageID) == 0 || len(owner.StageID) > 256 {
		writeErr(w, 400, "invalid_binding", "Work, generation and stage are required")
		return
	}
	var seq, version int64
	if q.Has("through_step") || q.Has("version") {
		seq, err = strconv.ParseInt(q.Get("through_step"), 10, 64)
		var versionErr error
		version, versionErr = strconv.ParseInt(q.Get("version"), 10, 64)
		if err != nil || versionErr != nil || seq < 0 || version < 1 || approverOnly(r.Context()) {
			writeErr(w, 400, "invalid_cutoff", "expected run version and committed step required")
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	reader := inspection.Reader{Store: s.Store, Artifacts: s.Artifacts}
	view, err := reader.Read(ctx, id.tenant, r.PathValue("run_id"), owner, version, seq)
	switch {
	case errors.Is(err, inspection.ErrChanged):
		writeErr(w, 409, "inspection_changed", "refresh the committed run before inspecting it")
	case errors.Is(err, inspection.ErrIncomplete):
		writeErr(w, 409, "incomplete_recording", "committed prefix, tool version or recording unavailable")
	case errors.Is(err, inspection.ErrLimit):
		writeErr(w, 413, "inspection_limit", "run exceeds inspection limits")
	case err != nil:
		s.storeErr(w, err)
	default:
		body, err := json.Marshal(view)
		if err != nil {
			s.storeErr(w, err)
			return
		}
		if len(body) > 2<<20 {
			writeErr(w, 413, "inspection_limit", "run exceeds inspection limits")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}
}
