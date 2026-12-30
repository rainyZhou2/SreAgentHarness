package natsbus

import (
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/nats-io/nats.go"

	"go-sre-harness/internal/natsconn"
	"go-sre-harness/internal/stream"
)

// NATS publishes deltas on core NATS (no JetStream persistence by design).
type NATS struct {
	nc  *nats.Conn
	log *slog.Logger
}

func ConnectNATS(url string, log *slog.Logger) (*NATS, error) {
	nc, err := natsconn.Connect(url, "sre-harness-stream")
	if err != nil {
		return nil, err
	}
	return &NATS{nc: nc, log: log}, nil
}

func (n *NATS) Close() { n.nc.Close() }

func subject(tenant, run string) string {
	clean := func(s string) string { return strings.NewReplacer(".", "_", "*", "_", ">", "_", " ", "_").Replace(s) }
	return "harness.delta." + clean(tenant) + "." + clean(run)
}

func (n *NATS) Publish(d stream.Delta) {
	b, _ := json.Marshal(d)
	_ = n.nc.Publish(subject(d.TenantID, d.RunID), b)
}

func (n *NATS) Subscribe(tenant, run string) (<-chan stream.Delta, func()) {
	ch := make(chan stream.Delta, 256)
	sub, err := n.nc.Subscribe(subject(tenant, run), func(m *nats.Msg) {
		var d stream.Delta
		if json.Unmarshal(m.Data, &d) == nil && d.TenantID == tenant {
			select {
			case ch <- d:
			default:
			}
		}
	})
	if err != nil {
		close(ch)
		return ch, func() {}
	}
	return ch, func() { _ = sub.Unsubscribe() }
}

// ---------- segment recorder ----------
