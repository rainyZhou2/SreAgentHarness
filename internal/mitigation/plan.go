package mitigation

import (
	"cmp"
	"encoding/json"
	"math"
	"slices"
)

type Load struct {
	Current, Maximum, Step                          int
	RPS, Tokens, Queue, PreviousQueue, DrainSeconds float64
	RPSPerReplica, TokensPerReplica, TTFT           float64
}

type Forecast struct {
	Replicas      int      `json:"replicas,omitempty"`
	EstimatedTTFT *float64 `json:"estimated_ttft_seconds,omitempty"`
	ExtraGPUs     int64    `json:"additional_gpus,omitempty"`
	ExtraUSD      *float64 `json:"additional_hourly_usd,omitempty"`
	ShiftRPS      int64    `json:"reserved_rps,omitempty"`
}

func Size(l Load) Forecast {
	f := Forecast{Replicas: l.Current}
	if l.Current < 1 || l.Maximum <= l.Current || l.Step < 1 {
		return f
	}
	drain := l.DrainSeconds
	if drain <= 0 {
		drain = 60
	}
	ceiling := l.Current + min(l.Step, l.Maximum-l.Current)
	target := float64(l.Current + 1)
	if l.RPSPerReplica > 0 {
		growth := max(0, (l.Queue-l.PreviousQueue)/60)
		target = max(target, math.Ceil((l.RPS+growth+l.Queue/drain)/l.RPSPerReplica))
	}
	if l.TokensPerReplica > 0 {
		target = max(target, math.Ceil(l.Tokens/l.TokensPerReplica))
	}
	f.Replicas = int(min(float64(ceiling), target))
	if l.RPSPerReplica > 0 && l.TTFT > 0 && l.Queue > 0 {
		wait := min(l.TTFT, l.Queue/l.RPSPerReplica/float64(l.Current))
		estimate := l.TTFT - wait + wait*float64(l.Current)/float64(f.Replicas)
		f.EstimatedTTFT = &estimate
	}
	return f
}

type Option struct {
	Action     string          `json:"action"`
	Target     string          `json:"target"`
	Args       json.RawMessage `json:"args,omitempty"`
	Blocked    string          `json:"blocked,omitempty"`
	Preference int             `json:"-"`
	Forecast
}

func Rank(options []Option) {
	slices.SortStableFunc(options, func(a, b Option) int {
		if (a.Blocked == "") != (b.Blocked == "") {
			if a.Blocked == "" {
				return -1
			}
			return 1
		}
		if n := cmp.Compare(a.Preference, b.Preference); n != 0 {
			return n
		}
		return cmp.Compare(a.Target, b.Target)
	})
}
