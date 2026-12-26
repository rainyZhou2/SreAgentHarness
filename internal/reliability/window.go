package reliability

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"
)

func decodeFields(data []byte, dst any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	return d.Decode(dst)
}

type Period struct {
	Service string    `json:"service"`
	From    time.Time `json:"from"`
	Until   time.Time `json:"until"`
}

func (p Period) Validate(now time.Time) error {
	if !ValidService(p.Service) || p.From.Year() < 1970 || !p.From.Before(p.Until) || p.Until.After(now) || p.Until.Sub(p.From) > 31*24*time.Hour ||
		!p.From.Equal(p.From.Truncate(time.Hour)) || !p.Until.Equal(p.Until.Truncate(time.Hour)) {
		return fmt.Errorf("%w: expected service and 1..744 closed clock hours", ErrInvalid)
	}
	return nil
}

type Capacity struct {
	PeakRPS     int64 `json:"peak_rps"`
	ForecastRPS int64 `json:"forecast_rps"`
	ReadyRPS    int64 `json:"ready_rps"`
	RollbackRPS int64 `json:"rollback_rps"`
}

func (c *Capacity) UnmarshalJSON(data []byte) error {
	type fields Capacity
	v := fields{-1, -1, -1, -1}
	if err := decodeFields(data, &v); err != nil {
		return err
	}
	*c = Capacity(v)
	return nil
}

type Task struct {
	Operation string `json:"operation"`
	Count     int64  `json:"count"`
	Seconds   int64  `json:"seconds"`
}

type ReleaseTraffic Traffic

func (c *ReleaseTraffic) UnmarshalJSON(data []byte) error {
	v := Traffic{Requests: -1, Good: -1}
	if err := decodeFields(data, &v); err != nil {
		return err
	}
	if v.Requests < 0 || v.Good < 0 || v.Good > v.Requests {
		return fmt.Errorf("%w: incomplete release counters", ErrInvalid)
	}
	*c = ReleaseTraffic(v)
	return nil
}

type Release struct {
	ChangeID  string          `json:"change_id"`
	PlannedAt *time.Time      `json:"planned_at,omitempty"`
	Canary    *ReleaseTraffic `json:"canary,omitempty"`
	Control   *ReleaseTraffic `json:"control,omitempty"`
}

type Window struct {
	Service   string    `json:"service"`
	Start     time.Time `json:"start"`
	Source    string    `json:"source"`
	TargetPPM int64     `json:"target_ppm"`
	Measurement
	Capacity *Capacity `json:"capacity"`
	Toil     []Task    `json:"toil"`
	Releases []Release `json:"releases"`
}

func (w *Window) UnmarshalJSON(data []byte) error {
	type fields Window
	v := fields{Measurement: Measurement{Traffic: Traffic{Requests: -1, Good: -1}}}
	if err := decodeFields(data, &v); err != nil {
		return err
	}
	*w = Window(v)
	return nil
}

func (w Window) Validate(now time.Time) error {
	if err := (Period{w.Service, w.Start, w.Start.Add(time.Hour)}).Validate(now); err != nil {
		return err
	}
	if err := w.Measurement.Validate(3600); err != nil {
		return err
	}
	if !ValidID(w.Source) || w.TargetPPM <= 0 || w.TargetPPM > 1e6 || len(w.Toil) > 32 || len(w.Releases) > 16 {
		return ErrInvalid
	}
	if c := w.Capacity; c != nil && (min(c.PeakRPS, c.ForecastRPS, c.ReadyRPS, c.RollbackRPS) < 0 || max(c.PeakRPS, c.ForecastRPS, c.ReadyRPS, c.RollbackRPS) > 1e10) {
		return fmt.Errorf("%w: capacity", ErrInvalid)
	}
	seen := map[string]bool{}
	for _, t := range w.Toil {
		if !ValidID(t.Operation) || seen[t.Operation] || t.Count <= 0 || t.Count > 1e6 || t.Seconds <= 0 || t.Seconds > 1e8 {
			return fmt.Errorf("%w: manual tasks", ErrInvalid)
		}
		seen[t.Operation] = true
	}
	clear(seen)
	for _, r := range w.Releases {
		if !ValidID(r.ChangeID) || seen[r.ChangeID] || (r.Canary == nil) != (r.Control == nil) ||
			r.Canary != nil && (!Traffic(*r.Canary).valid() || !Traffic(*r.Control).valid()) ||
			r.PlannedAt != nil && (r.PlannedAt.Year() < 1970 || r.PlannedAt.Year() > 9999) {
			return fmt.Errorf("%w: release or comparison groups", ErrInvalid)
		}
		seen[r.ChangeID] = true
	}
	return nil
}
