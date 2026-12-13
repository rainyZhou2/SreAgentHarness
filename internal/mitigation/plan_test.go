package mitigation

import "testing"

func TestRankAndSize(t *testing.T) {
	load := Load{Current: 3, Maximum: 9, Step: 2, RPS: 30, Tokens: 450, Queue: 60, PreviousQueue: 0, DrainSeconds: 30, RPSPerReplica: 10, TokensPerReplica: 100, TTFT: 3}
	got := Size(load)
	if got.Replicas != 5 || got.EstimatedTTFT == nil || *got.EstimatedTTFT != 2.2 {
		t.Fatalf("sizing %+v", got)
	}
	load.Tokens = 0
	if Size(load).Replicas != 4 {
		t.Fatal("ignored backlog")
	}
	load.RPS = 28
	if Size(load).Replicas != 4 {
		t.Fatal("ignored queue growth")
	}
	load.Tokens = 2000
	load.Maximum = 4
	if Size(load).Replicas != 4 {
		t.Fatal("exceeded pool bound")
	}
	load.Current = 4
	if Size(load).Replicas != 4 {
		t.Fatal("exceeded max")
	}
	c := []Option{{Action: "scale", Blocked: "no capacity"}, {Action: "rollback", Preference: 3}, {Action: "shift", Preference: 2}}
	Rank(c)
	if c[0].Action != "shift" || c[2].Blocked == "" {
		t.Fatal(c)
	}
}
