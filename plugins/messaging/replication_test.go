package messaging

import (
	"testing"

	"go-sre-harness/internal/plugin"
)

func TestReplicationSettings(t *testing.T) {
	for _, tc := range []struct {
		raw   string
		valid bool
	}{
		{`{"url":"nats://cluster"}`, true},
		{`{"replicas":3}`, true},
		{`{"replicas":0}`, false},
		{`{"replicas":6}`, false},
		{`{"replicas":"3"}`, false},
		{`{"replicas":1,"unknown":true}`, false},
	} {
		c := plugin.Config{Raw: []byte(tc.raw)}
		for _, check := range []func(plugin.Config) error{plugin.StrictConfig[BrokerConfig](), plugin.StrictConfig[EventBusConfig]()} {
			if err := check(c); (err == nil) != tc.valid {
				t.Errorf("config %s: %v", tc.raw, err)
			}
		}
	}
}
