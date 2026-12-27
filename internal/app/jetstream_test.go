package app

import (
	"encoding/json"
	"testing"
)

func TestJetStreamReplicas(t *testing.T) {
	for _, v := range []string{"-1", "0", "x", "6", "3", ""} {
		cfg, err := FromEnv(func(k string) string {
			return map[string]string{"HARNESS_NATS_URL": "nats://localhost:4222", "HARNESS_JETSTREAM_REPLICAS": v}[k]
		})
		if v != "3" && v != "" {
			if err == nil {
				t.Errorf("accepted invalid replica count %q", v)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, kind := range []string{"broker", "event_bus", "stream_bus"} {
			var item struct {
				Replicas int `json:"replicas"`
			}
			if err = json.Unmarshal(cfg.Plugins[kind][0].Config, &item); err != nil {
				t.Fatal(err)
			}
			want := 0
			if kind != "stream_bus" && v == "3" {
				want = 3
			}
			if item.Replicas != want {
				t.Errorf("%s replicas %d want %d", kind, item.Replicas, want)
			}
		}
	}
}
