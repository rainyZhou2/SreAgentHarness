//go:build quorum_drill

package jetstreambus

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"go-sre-harness/internal/notify"
)

type localBroker struct {
	file string
	proc *exec.Cmd
}

func (n *localBroker) start(t *testing.T, ctx context.Context) {
	t.Helper()
	n.proc = exec.CommandContext(ctx, "nats-server", "-c", n.file)
	if err := n.proc.Start(); err != nil {
		t.Fatal(err)
	}
}

func (n *localBroker) stop() {
	if n.proc != nil && n.proc.Process != nil {
		n.proc.Process.Kill()
		n.proc.Wait()
		n.proc = nil
	}
}

func localCluster(t *testing.T, ctx context.Context) ([]*localBroker, string) {
	t.Helper()
	var sockets []net.Listener
	defer func() {
		for _, l := range sockets {
			l.Close()
		}
	}()
	addr := func() string {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		sockets = append(sockets, l)
		return l.Addr().String()
	}
	routes := []string{addr(), addr(), addr()}
	clients := []string{addr(), addr(), addr()}
	secret := rand.Text()
	cluster := "local-" + rand.Text()
	var nodes []*localBroker
	for i := range routes {
		dir := t.TempDir()
		var peers []string
		for j, a := range routes {
			if i != j {
				peers = append(peers, fmt.Sprintf("%q", "nats://drill:"+secret+"@"+a))
			}
		}
		config := fmt.Sprintf(`server_name: "node-%d"
listen: %q
authorization { token: %q }
jetstream { store_dir: %q, max_file_store: 134217728, max_memory_store: 33554432 }
cluster {
 name: %q
 listen: %q
 authorization { user: "drill", password: %q }
 routes: [%s]
}`, i, clients[i], secret, filepath.Join(dir, "js"), cluster, routes[i], secret, strings.Join(peers, ","))
		n := &localBroker{file: filepath.Join(dir, "broker.conf")}
		if err := os.WriteFile(n.file, []byte(config), 0600); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(n.stop)
		nodes = append(nodes, n)
	}
	return nodes, "nats://" + secret + "@" + clients[0]
}

func TestQuorumLossAndRedelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	nodes, url := localCluster(t, ctx)
	for _, node := range nodes {
		node.start(t, ctx)
	}
	j, err := ConnectJetStream(ctx, url, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	streams := []struct{ name, subject, consumer string }{
		{notify.StreamName, "harness.run.wake", notify.ConsumerName},
		{notify.WorkStreamName, notify.WorkSubject, notify.WorkConsumerName},
	}
	for _, s := range streams {
		if _, err = j.js.CreateOrUpdateConsumer(ctx, s.name, jetstream.ConsumerConfig{Durable: s.consumer, AckPolicy: jetstream.AckExplicitPolicy, Replicas: 3}); err != nil {
			t.Fatal(err)
		}
		if err = j.Publish(ctx, s.subject, s.name+"-old", []byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	var stalled string
	caughtUp := func(c *jetstream.ClusterInfo) bool {
		if c == nil || c.Leader == "" || len(c.Replicas) != 2 {
			stalled = fmt.Sprintf("cluster state %+v", c)
			return false
		}
		for _, r := range c.Replicas {
			if !r.Current || r.Offline || r.Lag != 0 {
				stalled = fmt.Sprintf("replica %+v", r)
				return false
			}
		}
		return true
	}
	ready := func() bool {
		probe, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		for _, s := range streams {
			stream, err := j.js.Stream(probe, s.name)
			if err != nil {
				stalled = s.name + " " + err.Error()
				return false
			}
			if !caughtUp(stream.CachedInfo().Cluster) {
				stalled = s.name + " " + stalled
				return false
			}
			c, err := j.js.Consumer(probe, s.name, s.consumer)
			if err != nil {
				stalled = s.consumer + " " + err.Error()
				return false
			}
			if !caughtUp(c.CachedInfo().Cluster) {
				stalled = s.consumer + " " + stalled
				return false
			}
		}
		return true
	}
	wait := func() {
		t.Helper()
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for count := 0; !ready(); count++ {
			if count%50 == 0 {
				t.Log(stalled)
			}
			select {
			case <-ctx.Done():
				t.Fatal("stream or durable consumer did not converge", stalled)
			case <-tick.C:
			}
		}
	}
	wait()
	t.Log("all replicas ready, interrupting quorum")
	start := time.Now()
	for _, n := range nodes[1:] {
		n.stop()
	}
	for _, s := range streams {
		attempt, stop := context.WithTimeout(ctx, time.Second)
		err = j.Publish(attempt, s.subject, s.name+"-uncertain", []byte("uncertain"))
		stop()
		if err == nil {
			t.Fatal("published without quorum", s.name)
		}
		t.Logf("%s did not acknowledge without quorum: %v", s.name, err)
	}
	for _, n := range nodes[1:] {
		n.start(t, ctx)
	}
	wait()
	t.Logf("both streams and consumers current after %v", time.Since(start))
	for _, s := range streams {
		for _, id := range []string{"old", "uncertain", "new"} {
			if err = j.Publish(ctx, s.subject, s.name+"-"+id, []byte(id)); err != nil {
				t.Fatal(err)
			}
		}
		c, err := j.js.Consumer(ctx, s.name, s.consumer)
		if err != nil {
			t.Fatal(err)
		}
		var delivered []string
		for range 3 {
			msg, err := c.Next(jetstream.FetchMaxWait(5 * time.Second))
			if err != nil {
				t.Fatal(err)
			}
			delivered = append(delivered, string(msg.Data()))
			if err = msg.DoubleAck(ctx); err != nil {
				t.Fatal(err)
			}
		}
		info, err := c.Info(ctx)
		if err != nil || !slices.Equal(delivered, []string{"old", "uncertain", "new"}) || info.NumPending != 0 || info.NumAckPending != 0 {
			t.Fatalf("stream=%s delivered=%v err=%v", s.name, delivered, err)
		}
		t.Logf("%s acknowledged %v with no pending messages", s.name, delivered)
	}
}
