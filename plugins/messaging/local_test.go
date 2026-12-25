package messaging

import (
	"bytes"
	"strings"
	"testing"

	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/plugin"
)

func TestLocalBrokerReportsSaturation(t *testing.T) {
	host := plugin.NewHost("all", nil)
	host.Metrics = obs.NewMetrics()
	broker, err := plugin.BuildOne(t.Context(), plugin.Broker, host, plugin.Specs{plugin.NewSpec("local", LocalConfig{Buffer: 1})})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := broker.Publish(t.Context(), "", "", []byte("wake")); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	host.Metrics.Reg.Write(t.Context(), &buf)
	if !strings.Contains(buf.String(), "harness_local_wakeup_drops_total{reason=\"buffer_full\"} 1") {
		t.Fatal("local broker did not report dropped wakeup")
	}
}
