package inventory

import (
	"cmp"
	"hash/fnv"
	"maps"
	"math/bits"
	"slices"
	"strings"
	"time"
)

const (
	MaxClusters   = 64
	MaxCollectors = 256
	MaxCapacity   = 10000
	MaxColdStarts = 3
	MaxLoad       = 2048
)

type Collector struct {
	ID       string
	Capacity int
	Clusters []string
}

func ValidClusterUID(uid string) bool {
	return uid != "" && len(uid) <= 256 && strings.TrimSpace(uid) == uid && !strings.ContainsRune(uid, 0)
}

func (c Collector) Validate() error {
	if c.ID == "" || len(c.ID) > 256 || c.Capacity < 1 || c.Capacity > MaxCapacity || len(c.Clusters) > MaxClusters {
		return ErrScope
	}
	seen := map[string]bool{}
	for _, uid := range c.Clusters {
		if !ValidClusterUID(uid) || seen[uid] {
			return ErrScope
		}
		seen[uid] = true
	}
	return nil
}

// Quantize working sets to avoid reshuffling on each individual watch update.
func LoadUnits(objects, changes int, elapsed time.Duration) int {
	churn := int(float64(changes) * LeaseTTL.Seconds() / max(elapsed, time.Second).Seconds())
	units := min(MaxLoad, 1+(objects+churn)/1024)
	return 1 << bits.Len(uint(units-1))
}

func (i *Index) ObjectCount() int { return len(i.nodes) + len(i.pods) }

func affinity(uid, id string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(uid))
	h.Write([]byte{0})
	h.Write([]byte(id))
	return h.Sum64()
}

// Place large clusters first, minimizing projected load per unit of capacity.
// A UID-specific tie break makes the result independent of registration order.
func Assign(members []Collector, weights map[string]int) (map[string]string, error) {
	if len(members) > MaxCollectors {
		return nil, ErrScope
	}
	choices := map[string][]string{}
	capacities := map[string]int64{}
	for _, member := range members {
		if member.Validate() != nil || capacities[member.ID] != 0 {
			return nil, ErrScope
		}
		capacities[member.ID] = int64(member.Capacity)
		for _, uid := range member.Clusters {
			if weights[uid] < 0 || weights[uid] > MaxLoad {
				return nil, ErrScope
			}
			choices[uid] = append(choices[uid], member.ID)
		}
	}
	uids := slices.Sorted(maps.Keys(choices))
	slices.SortStableFunc(uids, func(a, b string) int { return cmp.Compare(max(1, weights[b]), max(1, weights[a])) })
	load := map[string]int64{}
	plan := make(map[string]string, len(uids))
	for _, uid := range uids {
		cost := int64(max(1, weights[uid]))
		best := slices.MinFunc(choices[uid], func(a, b string) int {
			if order := cmp.Compare((load[a]+cost)*capacities[b], (load[b]+cost)*capacities[a]); order != 0 {
				return order
			}
			if order := cmp.Compare(affinity(uid, a), affinity(uid, b)); order != 0 {
				return order
			}
			return cmp.Compare(a, b)
		})
		plan[uid] = best
		load[best] += cost
	}
	return plan, nil
}

type Shard struct {
	Active, Candidate     Lease
	Until, CandidateUntil time.Time
}

func (s Shard) Holds(l Lease, now time.Time) bool {
	return l.Owner != "" && (l == s.Active && s.Until.After(now) || l == s.Candidate && s.Candidate.Epoch > s.Active.Epoch && s.CandidateUntil.After(now))
}

func (s *Shard) AbortCandidate() {
	s.Candidate.Owner = ""
	s.CandidateUntil = time.Time{}
}

// Keep the incumbent running until promotion. Never recycle a failed warmup's epoch.
func (s *Shard) Reconcile(now time.Time, uid, member, desired string, canStart bool) (Lease, bool) {
	if s.Candidate.Owner != desired || !s.Holds(s.Candidate, now) {
		s.AbortCandidate()
	}
	if s.Active.Owner == member && s.Until.After(now) {
		s.Until = now.Add(LeaseTTL)
		return s.Active, false
	}
	if member != desired {
		return Lease{}, false
	}
	if s.Candidate.Owner == member {
		s.CandidateUntil = now.Add(LeaseTTL)
		return s.Candidate, false
	}
	if !canStart {
		return Lease{}, false
	}
	next := Lease{ClusterUID: uid, Owner: member, Epoch: max(s.Active.Epoch, s.Candidate.Epoch) + 1}
	if s.Active.Epoch == 0 {
		s.Active, s.Until = next, now.Add(LeaseTTL)
	} else {
		s.Candidate, s.CandidateUntil = next, now.Add(LeaseTTL)
	}
	return next, true
}
