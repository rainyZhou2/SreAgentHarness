//go:build quorum_drill && unix

package jetstreambus

import (
	"context"
	"syscall"
	"testing"
	"time"

	"go-sre-harness/internal/notify"
)

func TestSilentBrokerFailover(t *testing.T) {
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
	if j.nc.ConnectedServerName() != "node-0" {
		t.Fatal("did not connect to the isolated broker")
	}
	if err := j.Publish(ctx, notify.WorkSubject, "before", []byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := nodes[0].proc.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	recovery, stop := context.WithTimeout(ctx, 35*time.Second)
	defer stop()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-recovery.Done():
			t.Fatalf("silent broker still attached after %v", time.Since(start))
		case <-tick.C:
			if name := j.nc.ConnectedServerName(); name != "" && name != "node-0" {
				t.Logf("reconnected to %s after %v", name, time.Since(start))
				if err := j.Publish(recovery, notify.WorkSubject, "after", []byte("second")); err != nil {
					t.Fatal(err)
				}
				stream, err := j.js.Stream(recovery, notify.WorkStreamName)
				if err != nil {
					t.Fatal(err)
				}
				last, err := stream.GetLastMsgForSubject(recovery, notify.WorkSubject)
				if err != nil || last.Sequence != 2 || string(last.Data) != "second" {
					t.Fatalf("unexpected failover readback %v err=%v", last, err)
				}
				return
			}
		}
	}
}
