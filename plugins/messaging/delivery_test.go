package messaging

import (
	"go-sre-harness/internal/notify/jetstreambus"
	"go-sre-harness/internal/plugin"
	"testing"
	"time"
)

func TestDeliveryOptions(t *testing.T) {
	for _, tc := range []struct {
		raw   string
		valid bool
		wait  time.Duration
		batch int
	}{
		{"{}", true, 10 * time.Minute, 64},
		{`{"ack_wait":"50s","max_batch":1}`, true, 50 * time.Second, 1},
		{`{"ack_wait":"29s"}`, false, 0, 0},
		{`{"ack_wait":"0s"}`, false, 0, 0},
		{`{"ack_wait":"-1m"}`, false, 0, 0},
		{`{"ack_wait":"61m"}`, false, 0, 0},
		{`{"max_batch":0}`, false, 0, 0},
		{`{"max_batch":65}`, false, 0, 0},
	} {
		var cfg BrokerConfig
		c := plugin.Config{Raw: []byte(tc.raw)}
		err := c.Decode(&cfg)
		if err == nil {
			err = cfg.validateDelivery()
		}
		if (err == nil) != tc.valid {
			t.Errorf("config %s: %v", tc.raw, err)
			continue
		}
		if tc.valid {
			j := &jetstreambus.JetStream{AckWait: 10 * time.Minute, MaxBatch: 64}
			cfg.setDelivery(j)
			if j.AckWait != tc.wait || j.MaxBatch != tc.batch {
				t.Error(tc.raw, j)
			}
		}
	}
}
