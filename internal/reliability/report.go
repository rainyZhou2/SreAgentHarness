package reliability

import (
	"cmp"
	"slices"
	"time"

	"go-sre-harness/internal/impact"
)

type Budget struct {
	TargetPPM int64    `json:"target_ppm,omitempty"`
	Bad       int64    `json:"bad_requests"`
	Allowance *float64 `json:"allowed_bad_requests"`
	Remaining *float64 `json:"remaining"`
	Burn      *float64 `json:"burn_rate"`
}

func budget(t Traffic, target int64) Budget {
	b := Budget{TargetPPM: target, Bad: t.Requests - t.Good}
	if target > 0 && t.Requests > 0 {
		allowed := float64(t.Requests) * float64(1e6-target) / 1e6
		b.Allowance = &allowed
		b.Remaining = new(allowed - float64(b.Bad))
		if allowed > 0 {
			b.Burn = new(float64(b.Bad) / allowed)
		}
	}
	return b
}

type ReleaseRisk struct {
	RegressedHours []time.Time `json:"regressed_hours,omitempty"`
	UnpairedHours  []time.Time `json:"unpaired_hours,omitempty"`
	Release
	StartedAt     *time.Time `json:"started_at,omitempty"`
	GoodRateDelta *float64   `json:"good_rate_delta"`
}

type Report struct {
	Period
	Sources       []string      `json:"sources"`
	Hours         int           `json:"observed_hours"`
	Missing       []time.Time   `json:"missing_hours"`
	Metrics       Metrics       `json:"metrics"`
	Budget        Budget        `json:"budget"`
	LastHour      Budget        `json:"last_hour_budget"`
	Capacity      *Capacity     `json:"capacity"`
	HeadroomRPS   *int64        `json:"headroom_rps"`
	ToilHours     int           `json:"toil_hours"`
	ToilSeconds   int64         `json:"toil_seconds"`
	RepeatedTasks int64         `json:"repeated_tasks"`
	Tasks         []Task        `json:"tasks"`
	Releases      []ReleaseRisk `json:"releases"`
	Risks         []string      `json:"risks"`
}

func (r *Report) risk(code string) {
	if !slices.Contains(r.Risks, code) {
		r.Risks = append(r.Risks, code)
	}
}

// Summarize consumes ascending, non-overlapping observations and visible ledger changes.
func Summarize(p Period, windows []Window, changes []impact.Change) (Report, error) {
	r := Report{Period: p, Hours: len(windows), Risks: []string{}, Missing: []time.Time{}, Tasks: []Task{}, Releases: []ReleaseRisk{}}
	if err := p.Validate(p.Until); err != nil {
		return Report{}, err
	}
	sources := map[string]bool{}
	tasks := map[string]Task{}
	releases := map[string]ReleaseRisk{}
	var rows []Measurement
	next := p.From
	var target int64
	for i, w := range windows {
		if w.Service != p.Service || w.Start.Before(next) || w.Validate(p.Until) != nil {
			return Report{}, ErrInvalid
		}
		for next.Before(w.Start) {
			r.Missing = append(r.Missing, next)
			next = next.Add(time.Hour)
		}
		next = next.Add(time.Hour)
		if i == 0 {
			target = w.TargetPPM
		} else if target != w.TargetPPM {
			r.risk("target_changed")
			target = 0
		}
		if !sources[w.Source] {
			r.Sources = append(r.Sources, w.Source)
			sources[w.Source] = true
		}
		rows = append(rows, w.Measurement)
		if w.Toil != nil {
			r.ToilHours++
		}
		for _, t := range w.Toil {
			task := tasks[t.Operation]
			task.Operation = t.Operation
			task.Count += t.Count
			task.Seconds += t.Seconds
			tasks[t.Operation] = task
			r.ToilSeconds += t.Seconds
		}
		for _, v := range w.Releases {
			rr := releases[v.ChangeID]
			rr.ChangeID = v.ChangeID
			if v.PlannedAt != nil {
				rr.PlannedAt = v.PlannedAt
			}
			if v.Canary != nil {
				if v.Canary.Requests == 0 || v.Control.Requests == 0 {
					rr.UnpairedHours = append(rr.UnpairedHours, w.Start)
					r.risk("canary_unknown")
					releases[v.ChangeID] = rr
					continue
				}
				if *ratio(v.Canary.Good, v.Canary.Requests) < *ratio(v.Control.Good, v.Control.Requests) {
					rr.RegressedHours = append(rr.RegressedHours, w.Start)
					r.risk("canary_regression")
				}
				if rr.Canary == nil {
					rr.Canary, rr.Control = &ReleaseTraffic{}, &ReleaseTraffic{}
				}
				rr.Canary.Requests += v.Canary.Requests
				rr.Canary.Good += v.Canary.Good
				rr.Control.Requests += v.Control.Requests
				rr.Control.Good += v.Control.Good
			}
			releases[v.ChangeID] = rr
		}
		if next.Equal(p.Until) {
			r.LastHour = budget(w.Traffic, w.TargetPPM)
			r.Capacity = w.Capacity
		}
	}
	if len(windows) == 0 || next.Before(p.Until) || windows[len(windows)-1].Releases == nil {
		r.risk("release_schedule_unknown")
	}
	for next.Before(p.Until) {
		r.Missing = append(r.Missing, next)
		next = next.Add(time.Hour)
	}
	for _, t := range tasks {
		r.Tasks = append(r.Tasks, t)
		r.RepeatedTasks += t.Count - 1
	}
	slices.SortFunc(r.Tasks, func(a, b Task) int {
		return cmp.Or(cmp.Compare(b.Seconds, a.Seconds), cmp.Compare(a.Operation, b.Operation))
	})
	r.Metrics = Aggregate(rows)
	r.Budget = budget(r.Metrics.Traffic, target)
	if len(r.Missing) > 0 {
		r.risk("missing_hours")
		r.Budget = Budget{Bad: r.Budget.Bad, TargetPPM: target}
	}
	if r.Metrics.Requests == 0 {
		r.risk("no_traffic")
	}
	if r.Metrics.USDPerGood == nil || (r.Metrics.ServiceCostMicros == nil && r.Metrics.GPUMinutes == nil) {
		r.risk("cost_unknown")
	}
	if r.ToilHours != r.Hours {
		r.risk("toil_incomplete")
	}
	if r.Metrics.Review == nil || r.Metrics.Review.Alerts != r.Metrics.Review.Reviewed {
		r.risk("review_incomplete")
	}
	if r.Metrics.ImpactMinutes == nil {
		r.risk("impact_unknown")
	}
	if b := r.Budget; b.Remaining != nil && *b.Remaining <= 0 && b.Bad > 0 {
		r.risk("budget_exhausted")
	}
	if b := r.LastHour; b.Remaining == nil {
		r.risk("recent_traffic_unknown")
	} else if *b.Remaining < 0 {
		r.risk("recent_burn")
	}
	if c := r.Capacity; c != nil {
		r.HeadroomRPS = new(c.ReadyRPS - c.RollbackRPS - max(c.ForecastRPS, c.PeakRPS))
		if *r.HeadroomRPS < 0 {
			r.risk("capacity_shortfall")
		}
		if c.RollbackRPS == 0 {
			r.risk("rollback_unreserved")
		}
	} else {
		r.risk("capacity_unknown")
	}
	r.assessReleases(releases, changes)
	slices.Sort(r.Risks)
	return r, nil
}

func (r *Report) assessReleases(releases map[string]ReleaseRisk, changes []impact.Change) {
	for _, c := range changes {
		if c.Category != impact.CategoryRelease || !slices.Contains(c.AffectedSubjects, r.Service) || c.StartedAt.Before(r.From) || !c.StartedAt.Before(r.Until) {
			continue
		}
		v := releases[c.ID]
		v.ChangeID = c.ID
		v.StartedAt = &c.StartedAt
		releases[c.ID] = v
	}
	for _, v := range releases {
		if v.Canary != nil && v.Canary.Requests > 0 && v.Control.Requests > 0 {
			v.GoodRateDelta = new(*ratio(v.Canary.Good, v.Canary.Requests) - *ratio(v.Control.Good, v.Control.Requests))
			if *v.GoodRateDelta < 0 {
				r.risk("canary_regression")
			}
		} else if v.StartedAt != nil || v.PlannedAt == nil || v.PlannedAt.Before(r.Until) {
			r.risk("canary_unknown")
		}
		r.Releases = append(r.Releases, v)
	}
	slices.SortFunc(r.Releases, func(a, b ReleaseRisk) int { return cmp.Compare(a.ChangeID, b.ChangeID) })
}
