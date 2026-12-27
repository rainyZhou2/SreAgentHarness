package jetstreamcfg

import (
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func TestReconcilePreservesClusterSettings(t *testing.T) {
	have := jetstream.StreamConfig{Name: "jobs", Replicas: 3, MaxBytes: 500, Retention: jetstream.WorkQueuePolicy, Placement: &jetstream.Placement{Cluster: "east"}}
	want := jetstream.StreamConfig{Name: "jobs", Retention: jetstream.WorkQueuePolicy, Duplicates: time.Minute}
	changed, err := reconcile(&have, want)
	if err != nil || !changed || have.Replicas != 3 || have.MaxBytes != 500 || have.Placement.Cluster != "east" {
		t.Fatalf("cluster settings lost: %+v %v", have, err)
	}
	if changed, err = reconcile(&have, want); err != nil || changed {
		t.Fatalf("non-idempotent update %v", err)
	}
	for _, n := range []int{1, 5} {
		want.Replicas = n
		if _, err = reconcile(&have, want); !errors.Is(err, ErrConfig) || have.Replicas != 3 {
			t.Fatalf("resized live stream %d: %v", n, err)
		}
	}
	want.Replicas = 3
	want.Subjects = []string{"another.subject"}
	if _, err = reconcile(&have, want); !errors.Is(err, ErrConfig) {
		t.Fatal("overwrote another stream")
	}
}
