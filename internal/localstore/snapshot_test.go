package localstore

import (
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/extensions"
	contracts "go-sre-harness/internal/store"
)

// stateSnapshot copies the maps and mutable slices touched by buffered
// commands and Kernel operations. Other nested data is replaced by handlers
// rather than modified through shared pointers.
type stateSnapshot struct {
	runs       map[string]domain.Run
	runByKey   map[string]string
	steps      map[string]domain.Step
	attempts   map[string]attempt
	sessions   map[string]domain.Session
	sessionKey map[string]string
	branches   map[string]domain.Branch
	turns      map[string]domain.Turn
	profiles   map[string]profileRec
	flows      map[string]domain.FlowSnapshot
	flowInputs map[string]flowInput
	intents    map[string]domain.ActionIntent
	intentStep map[string]string
	approvals  map[string]approvalRec
	decisions  map[string][]decisionRec
	grants     map[string]grantRec
	kv         map[string]kvRec
	effects    map[string]effectRec
	outbox     map[string]domain.OutboxMessage

	extensions  map[string]extensions.Record
	toolOff     map[string]map[string]bool
	outputRevs  map[string][]contracts.OutputRevision
	modelReqs   map[string]modelReqRec
	checkpoints map[string]checkpointRec
	memories    map[string]memoryRec
	memHits     map[string][]memoryHitRec
	compactions map[string]compactRec
	snapshots   map[string]string
}

func cloneMap[K comparable, V any](m map[K]V) map[K]V {
	out := make(map[K]V, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneSliceMap[K comparable, V any](m map[K][]V) map[K][]V {
	out := make(map[K][]V, len(m))
	for k, v := range m {
		out[k] = append([]V(nil), v...)
	}
	return out
}

func cloneNestedMap[K comparable, V comparable](m map[K]map[V]bool) map[K]map[V]bool {
	out := make(map[K]map[V]bool, len(m))
	for k, v := range m {
		out[k] = cloneMap(v)
	}
	return out
}

func (s *Store) snapshotStateLocked() *stateSnapshot {
	return &stateSnapshot{
		runs: cloneMap(s.runs), runByKey: cloneMap(s.runByKey), steps: cloneMap(s.steps), attempts: cloneMap(s.attempts),
		sessions: cloneMap(s.sessions), sessionKey: cloneMap(s.sessionKey), branches: cloneMap(s.branches),
		turns: cloneMap(s.turns), profiles: cloneMap(s.profiles),
		flows: cloneFlows(s.flows), flowInputs: cloneMap(s.flowInputs), intents: cloneMap(s.intents),
		intentStep: cloneMap(s.intentStep), approvals: cloneMap(s.approvals), decisions: cloneSliceMap(s.decisions),
		grants: cloneMap(s.grants), kv: cloneMap(s.kv), effects: cloneMap(s.effects), outbox: cloneMap(s.outbox),

		extensions: cloneMap(s.extensions), toolOff: cloneNestedMap(s.toolOff),
		outputRevs: cloneSliceMap(s.outputRevs), modelReqs: cloneMap(s.modelReqs),
		checkpoints: cloneMap(s.checkpoints), memories: cloneMap(s.memories), memHits: cloneSliceMap(s.memHits),
		compactions: cloneMap(s.compactions), snapshots: cloneMap(s.snapshots),
	}
}

// cloneFlows copies mutable node slices: finishing a child mutates its parent
// node in place, so a shallow map clone cannot roll that mutation back.
func cloneFlows(in map[string]domain.FlowSnapshot) map[string]domain.FlowSnapshot {
	out := cloneMap(in)
	for key, flow := range out {
		flow.Nodes = append([]domain.FlowNodeRun(nil), flow.Nodes...)
		out[key] = flow
	}
	return out
}
