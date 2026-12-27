package api

import (
	"fmt"
	"net/http"
	"strconv"
)

func pageLimit(w http.ResponseWriter, r *http.Request, fallback, maximum int) (int, bool) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return fallback, true
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > maximum {
		writeErr(w, http.StatusBadRequest, "invalid_limit", fmt.Sprintf("limit must be 1..%d", maximum))
		return 0, false
	}
	return n, true
}

func writePage[T any](w http.ResponseWriter, key string, items []T, next string) {
	response := map[string]any{key: items}
	if next != "" {
		response["next_cursor"] = next
	}
	writeJSON(w, http.StatusOK, response)
}
