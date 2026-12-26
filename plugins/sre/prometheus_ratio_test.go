package sre

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/tools"
)

func TestRatioUsesAllOutcomes(t *testing.T) {
	const args = `{"counter":"requests_total","outcome_label":"result","failure":"error","group_by":["service"],"window_seconds":30}`
	for _, tc := range []struct {
		name, result string
		valid        bool
	}{
		{"both", `{"metric":{"service":"cart","result":"error"},"value":[100,"3"]},{"metric":{"service":"cart","result":"ok"},"value":[100,"3"]}`, true},
		{"skew", `{"metric":{"service":"cart","result":"error"},"value":[100,"3"]},{"metric":{"service":"cart","result":"ok"},"value":[80,"3"]}`, false},
		{"nan", `{"metric":{"service":"cart","result":"error"},"value":[100,"NaN"]}`, false},
		{"missing", `{"metric":{"service":"cart"},"value":[100,"6"]}`, false},
		{"empty", "", false},
		{"idle", `{"metric":{"service":"cart","result":"error"},"value":[100,"0"]}`, false},
		{"duplicate", `{"metric":{"service":"cart","result":"ok"},"value":[100,"3"]},{"metric":{"service":"cart","result":"ok"},"value":[100,"3"]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
				if q := r.URL.Query().Get("query"); q != "sum by (service,result) (rate(requests_total[30s]))" {
					t.Errorf("query=%q", q)
				}
				stamp := r.URL.Query().Get("time")
				if stamp == "" {
					stamp = "100"
				}
				fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[%s]}}`, strings.ReplaceAll(tc.result, "[100,", "["+stamp+","))
			})
			set, err := Build(Config{Tenant: "shop", Prometheus: &PrometheusConfig{HTTPConfig: capability.HTTPConfig{URL: srv.URL}}}, capability.Options{})
			if err != nil {
				t.Fatal(err)
			}
			tool, ok := tools.NewRegistry(set.Tools()...).Lookup("prometheus.error_ratio")
			if !ok {
				t.Fatal("missing verified ratio tool")
			}
			raw, err := tool.Invoke(t.Context(), "", json.RawMessage(args))
			if !tc.valid {
				if err == nil {
					t.Fatalf("accepted %s", raw)
				}
				return
			}
			var got struct {
				Groups []struct{ Failed, Total, Ratio float64 }
			}
			if err != nil || json.Unmarshal(raw, &got) != nil || len(got.Groups) != 1 || got.Groups[0].Failed != 3 || got.Groups[0].Total != 6 || got.Groups[0].Ratio != .5 {
				t.Fatalf("%s %v", raw, err)
			}
			for _, bad := range []string{`{"counter":"foo{}","outcome_label":"code","failure":"err","window_seconds":30}`, `{"counter":"req","outcome_label":"result","group_by":["result"],"failure":"err","window_seconds":30}`, `{"counter":"req","outcome_label":"result","failure":"err","window_seconds":30,"match":{"result":"err"}}`} {
				if _, err = tool.Invoke(t.Context(), "", json.RawMessage(bad)); err == nil {
					t.Errorf("accepted %s", bad)
				}
			}
		})
	}
}
