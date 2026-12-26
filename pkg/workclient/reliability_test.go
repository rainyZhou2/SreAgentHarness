package workclient

import (
	"net/http"
	"testing"
	"time"
)

func TestReliabilityClient(t *testing.T) {
	c := New("http://harness.test", "tok")
	const service = "service://prod/search"
	at := time.Date(2026, 4, 5, 10, 0, 0, 0, time.UTC)
	c.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == "POST" && r.URL.Path == "/api/reliability/windows" {
			return jsonHTTPResp(201, `{"created":true}`), nil
		}
		if r.URL.Path != "/api/reliability" || r.URL.Query().Get("service") != service || r.URL.Query().Get("until") != at.Format(time.RFC3339) {
			t.Fatal(r.URL)
		}
		return jsonHTTPResp(200, `{"observed_hours":1,"metrics":{"requests":20,"usd_per_good_request":null}}`), nil
	})}
	if ok, err := c.RecordServiceWindow(t.Context(), ServiceWindow{Service: service}); err != nil || !ok {
		t.Fatal(err)
	}
	if r, err := c.ServiceReliability(t.Context(), ServicePeriod{Service: service, Until: at}); err != nil || r.Hours != 1 || r.Metrics.Requests != 20 || r.Metrics.USDPerGood != nil {
		t.Fatal(r, err)
	}
}
