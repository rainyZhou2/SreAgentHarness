package openai

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	gw "go-sre-harness/internal/gateway"
)

type lostResponse struct{}

func (lostResponse) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("lost response")
}

func TestTransportFailureDoesNotPermitFallback(t *testing.T) {
	p := New(Config{BaseURL: "https://provider.invalid", HTTPClient: &http.Client{Transport: lostResponse{}}})
	err := p.Stream(t.Context(), gw.OpenAICompatibleEndpoint("m", 1000, 100), gw.Request{}, nil)
	ge, ok := gw.AsError(err)
	if !ok || !ge.Sent || ge.Fallbackable() || ge.Retryable() {
		t.Fatal(err)
	}
}

type replyTransport func(*http.Request) (*http.Response, error)

func (f replyTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestIncompleteToolStreamAndRedirectFailClosed(t *testing.T) {
	for _, body := range []string{"redirect", "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"write\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n"} {
		calls := 0
		client := &http.Client{Transport: replyTransport(func(req *http.Request) (*http.Response, error) {
			calls++
			if body == "redirect" {
				return &http.Response{StatusCode: 307, Header: http.Header{"Location": []string{"https://elsewhere.invalid"}}, Body: http.NoBody, Request: req}, nil
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
		})}
		p := New(Config{BaseURL: "https://provider.invalid", HTTPClient: client})
		tools := 0
		err := p.Stream(t.Context(), gw.OpenAICompatibleEndpoint("m", 1000, 100), gw.Request{}, func(ev gw.Event) {
			if ev.Type == gw.EvToolCallComplete {
				tools++
			}
		})
		if err == nil || calls != 1 || tools != 0 {
			t.Errorf("err=%v calls=%d tools=%d", err, calls, tools)
		}
	}
}
