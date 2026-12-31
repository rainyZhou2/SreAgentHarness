package workbench

import (
	"slices"
	"strconv"
	"strings"
)

type queueMeasurements struct {
	rows  []string
	above map[int]bool
}

func (q queueMeasurements) hasBreach() bool {
	for _, above := range q.above {
		if above {
			return true
		}
	}
	return false
}

// Keep every clause in the original evidence. In the review, measurements
// with explicit limits precede incomplete ones regardless of their values.
func compareQueues(labels, summaries []string) (queueMeasurements, bool) {
	q := queueMeasurements{above: make(map[int]bool)}
	var missing []string
	for i, summary := range summaries {
		var known, unknown []string
		for clause := range strings.SplitSeq(summary, ";") {
			clause = strings.TrimSpace(clause)
			fields := strings.Fields(clause)
			if len(fields) < 2 || fields[1] != "queue" {
				unknown = append(unknown, clause)
				continue
			}
			idx := slices.Index(labels, fields[0])
			if _, duplicate := q.above[idx]; duplicate || idx <= 0 || len(fields) != 3 && len(fields) != 5 {
				return queueMeasurements{}, false
			}
			value, err := strconv.ParseUint(fields[2], 10, 64)
			if err != nil {
				return queueMeasurements{}, false
			}
			if len(fields) == 3 {
				q.above[idx] = false
				missing = append(missing, clause+" (limit unknown)")
				unknown = append(unknown, clause)
				continue
			}
			limit, closed := strings.CutSuffix(fields[4], ")")
			bound, err := strconv.ParseUint(limit, 10, 64)
			if fields[3] != "(limit" || !closed || err != nil {
				return queueMeasurements{}, false
			}
			relation := "equal to"
			if value > bound {
				relation = "above"
			} else if value < bound {
				relation = "below"
			}
			q.above[idx] = value > bound
			q.rows = append(q.rows, fields[0]+" queue "+fields[2]+" ("+relation+" limit "+limit+")")
			known = append(known, clause)
		}
		summaries[i] = strings.Join(append(known, unknown...), "; ")
	}
	q.rows = append(q.rows, missing...)
	return q, len(q.rows) > 0
}
