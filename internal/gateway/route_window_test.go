package gateway

import (
	"testing"
	"time"
)

func TestInputWindowReservesOutputAndFraming(t *testing.T) {
	ep := OpenAICompatibleEndpoint("small", 32768, 4096)
	p := RoutePolicy{Endpoints: []Endpoint{ep}, Aliases: map[string][]string{"a": {ep.ID}}}
	q := Request{ModelAlias: "a", MaxOutputTokens: 4096}
	for _, n := range []int64{25600, 25601} {
		cs, err := p.Route(q, Scope{}, n, nil, nil, time.Time{})
		if n == 25600 {
			if err != nil || len(cs) != 1 {
				t.Fatal(cs, err)
			}
		} else if ge, ok := AsError(err); !ok || ge.Code != ErrContextWindowExceeded {
			t.Errorf("overflow: %+v %v", cs, err)
		}
	}
}
