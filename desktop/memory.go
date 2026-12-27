package main

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
)

// Personal memory: the preferences the agent keeps about the signed-in user
// (language, format, defaults). The server shows and changes only the
// caller's own, so these calls need no user argument.

// MyMemories lists the user's personal memories.
func (a *App) MyMemories() (map[string]any, error) { return a.get("/api/me/memories") }

// SetMyMemory creates or revises one personal memory. The server rejects
// text that reads like instructions to the agent and redacts secrets; the
// response says how many values were redacted.
func (a *App) SetMyMemory(key, value string) (map[string]any, error) {
	key, value = strings.TrimSpace(key), strings.TrimSpace(value)
	if key == "" || value == "" {
		return nil, errors.New(a.tr("a name and a value are required", "需要填写名称和内容"))
	}
	c, err := a.c()
	if err != nil {
		return nil, err
	}
	var out map[string]any
	return out, c.Do(a.ctx, http.MethodPut, "/api/me/memories/"+url.PathEscape(key), map[string]string{"value": value}, &out)
}

// DeleteMyMemory removes (archives) one personal memory.
func (a *App) DeleteMyMemory(key string) error {
	c, err := a.c()
	if err != nil {
		return err
	}
	return c.Do(a.ctx, http.MethodDelete, "/api/me/memories/"+url.PathEscape(strings.TrimSpace(key)), nil, nil)
}

type LearnedMemoryPage struct {
	Memories   []map[string]any `json:"memories"`
	NextCursor string           `json:"next_cursor,omitempty"`
	AtLimit    bool             `json:"at_limit,omitempty"`
}

func (a *App) LearnedMemoriesPage(status, query, cursor string) (LearnedMemoryPage, error) {
	var page LearnedMemoryPage
	switch status {
	case "CANDIDATE", "VERIFIED", "APPROVED", "STALE":
	default:
		return page, errors.New("invalid learned memory status")
	}
	if len(query) > 1024 || len(cursor) > 2048 {
		return page, errors.New("invalid memory query or cursor")
	}
	c, err := a.c()
	if err != nil {
		return page, err
	}
	params := url.Values{"limit": {"200"}, "status": {status}, "q": {query}, "cursor": {cursor}}
	if err := c.Get(a.ctx, "/api/memories?"+params.Encode(), &page); err != nil {
		return LearnedMemoryPage{}, err
	}
	if page.Memories == nil {
		return LearnedMemoryPage{}, errors.New("invalid learned memory response")
	}
	// Some servers cap results without issuing cursors. Count before hiding personal memories.
	page.AtLimit = len(page.Memories) >= 200 && page.NextCursor == ""
	visible := page.Memories[:0]
	for _, m := range page.Memories {
		if m["scope"] != "user" {
			visible = append(visible, m)
		}
	}
	page.Memories = visible
	return page, nil
}

func (a *App) CurationSuggestions() (map[string]any, error) {
	return a.get("/api/memory/curation?status=PENDING&limit=200")
}

// RunCuration asks the server to look for memories worth setting aside
// (duplicates, facts superseded by newer ones, lessons later verified runs
// refuted, memories nobody retrieves). It only creates suggestions.
func (a *App) RunCuration() (map[string]any, error) {
	c, err := a.c()
	if err != nil {
		return nil, err
	}
	var out map[string]any
	return out, c.Do(a.ctx, http.MethodPost, "/api/memory/curation/run", map[string]string{}, &out)
}

// DecideCuration applies (sets the memories aside) or dismisses
// a suggestion.
func (a *App) DecideCuration(id, decision, reason string) error {
	if id == "" || (decision != "apply" && decision != "dismiss") {
		return errors.New("invalid decision")
	}
	c, err := a.c()
	if err != nil {
		return err
	}
	return c.Do(a.ctx, http.MethodPost, "/api/memory/curation/"+url.PathEscape(id)+"/decide",
		map[string]string{"decision": decision, "reason": reason}, nil)
}

// ApproveMemory is version-pinned. Only the verifier can make a revision eligible.
func (a *App) ApproveMemory(id string, expectedVersion int64) error {
	if id == "" || expectedVersion < 1 {
		return errors.New("invalid memory approval")
	}
	c, err := a.c()
	if err != nil {
		return err
	}
	return c.Do(a.ctx, http.MethodPost, "/api/memories/"+url.PathEscape(id)+"/approve",
		map[string]int64{"expected_version": expectedVersion}, nil)
}

func (a *App) ReviewMemory(id, expectedStatus, decision, reason string) error {
	reject := decision == "reject" && (expectedStatus == "CANDIDATE" || expectedStatus == "VERIFIED")
	archive := decision == "archive" && (expectedStatus == "APPROVED" || expectedStatus == "STALE")
	if id == "" || (!reject && !archive) {
		return errors.New("invalid review request")
	}
	c, err := a.c()
	if err != nil {
		return err
	}
	return c.Do(a.ctx, http.MethodPost, "/api/memories/"+url.PathEscape(id)+"/transition",
		map[string]string{"expected_status": expectedStatus, "to": "REVOKED", "reason": reason}, nil)
}

// ReviseMemory returns changed learned memories to CANDIDATE for fresh verification.
func (a *App) ReviseMemory(id string, expectedVersion int64, title, content, reason string, evidenceRefs []string) (map[string]any, error) {
	if id == "" || expectedVersion < 1 || strings.TrimSpace(title) == "" || strings.TrimSpace(content) == "" {
		return nil, errors.New("invalid memory revision")
	}
	c, err := a.c()
	if err != nil {
		return nil, err
	}
	var out map[string]any
	body := map[string]any{"expected_version": expectedVersion, "title": title, "content": content, "reason": reason}
	if len(evidenceRefs) > 0 {
		body["evidence_refs"] = evidenceRefs
	}
	return out, c.Do(a.ctx, http.MethodPatch, "/api/memories/"+url.PathEscape(id), body, &out)
}
