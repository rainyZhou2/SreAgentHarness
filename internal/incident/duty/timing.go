package duty

import "time"

type Timing struct {
	Detection       *float64 `json:"detection"`
	Acknowledgement *float64 `json:"acknowledgement"`
	Mitigation      *float64 `json:"mitigation"`
	Recovery        *float64 `json:"sustained_recovery"`
}

func (s State) Times(stopped, recovered *time.Time) Timing {
	seconds := func(end *time.Time) *float64 {
		if s.FirstSymptomAt == nil || s.FirstSymptomAt.IsZero() || end == nil || end.Before(*s.FirstSymptomAt) {
			return nil
		}
		v := end.Sub(*s.FirstSymptomAt).Seconds()
		return &v
	}
	return Timing{Detection: seconds(s.DetectedAt), Acknowledgement: seconds(s.AcknowledgedAt), Mitigation: seconds(stopped), Recovery: seconds(recovered)}
}
