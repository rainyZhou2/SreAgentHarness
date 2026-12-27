package pg

import contracts "go-sre-harness/internal/store"

func historyCursor(raw string, timeline bool, filters ...any) (contracts.PageCursor, error) {
	c, err := contracts.ParsePageCursor(raw, timeline, filters...)
	if err != nil || c.ID != "" && !validID(c.ID) {
		return contracts.PageCursor{}, contracts.ErrPageCursor
	}
	return c, nil
}
