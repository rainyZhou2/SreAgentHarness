package experience

import (
	"testing"
	"time"

	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/work"
)

func TestSymptomTimingDenominators(t *testing.T) {
	at := time.Now()
	detect := at.Add(time.Second)
	stop := at.Add(4 * time.Second)
	recoverAt := at.Add(30 * time.Second)
	state := duty.State{FirstSymptomAt: &at, DetectedAt: &detect}
	times := state.Times(&stop, &recoverAt)
	if times.Acknowledgement != nil || *times.Detection != 1 || *times.Mitigation != 4 || *times.Recovery != 30 {
		t.Fatal(times)
	}
	report := Summarize([]Sample{{WorkID: "a", Status: work.StatusSucceeded, SymptomSeconds: &times}, {WorkID: "b", Status: work.StatusFailed}})
	if report.Mitigation.Samples != 1 || *report.Sustained.Value != 30 || report.Acknowledgement.Value != nil || report.MTTR.Value != nil {
		t.Fatal(report)
	}
	state.FirstSymptomAt = &recoverAt
	if state.Times(&stop, nil).Mitigation != nil {
		t.Fatal("negative interval")
	}
	state.FirstSymptomAt = nil
	if state.Times(&stop, &recoverAt).Recovery != nil {
		t.Fatal("unknown symptom")
	}
}
