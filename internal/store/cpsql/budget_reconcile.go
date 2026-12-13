package cpsql

import "go-sre-harness/internal/action"

func confirmedRegression(r action.Record) bool {
	return r.RecommendCompensation && r.DispatchClass == action.ConfirmedApplied &&
		r.Inspect != nil && r.Inspect.Ready != nil && *r.Inspect.Ready &&
		r.Inspect.Applied != nil && *r.Inspect.Applied
}
