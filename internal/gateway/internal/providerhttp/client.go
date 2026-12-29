package providerhttp

import (
	"net/http"
	"time"
)

// A redirect can replay a billable POST outside the ledger's send claim.
func SingleAttempt(base *http.Client) *http.Client {
	var client http.Client
	if base != nil {
		client = *base
	}
	if client.Timeout <= 0 {
		client.Timeout = 10 * time.Minute
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &client
}
