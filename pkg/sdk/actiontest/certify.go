package actiontest

import (
	"testing"

	"go-sre-harness/internal/action/actiontest"
)

type (
	Fault  = actiontest.Fault
	Case   = actiontest.Case
	Report = actiontest.Report
)

const (
	None         = actiontest.None
	Refuse       = actiontest.Refuse
	LoseResponse = actiontest.LoseResponse
	Unreachable  = actiontest.Unreachable
)

func Certify(t *testing.T, c Case) Report {
	t.Helper()
	return actiontest.Certify(t, c)
}
