package outsum

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Drain fixed-depth parse tree clustering for log streams (§9.1 #1).
//
// Each log line (after stripping the leading timestamp) is tokenized on
// whitespace, variable tokens (carrying digits or hex ids) become "<*>",
// and tokens walk a length -> prefix-token parse tree up to drainDepth.
// Leaf clusters merge lines whose token similarity meets drainSimThreshold,
// generalized in place to "<*>", while preserving first/last timestamps,
// line-number references into the raw artifact, and severity levels.
const (
	drainDepth        = 4
	drainSimThreshold = 0.5
	drainMaxChildren  = 64
	drainMaxClusters  = 256
)

type drainCluster struct {
	tokens    []string
	count     int
	firstLine int
	lastLine  int
	firstAt   time.Time
	lastAt    time.Time
	maxLevel  int // 3=fatal, 2=error, 1=warn, 0=other
	sample    string
}

type drainNode struct {
	children map[string]*drainNode
	clusters []*drainCluster
}

type drainTree struct {
	byLen    map[int]*drainNode
	clusters []*drainCluster
}

func newDrainTree() *drainTree {
	return &drainTree{byLen: map[int]*drainNode{}}
}

func levelRank(lvl string) int {
	switch lvl {
	case "fatal":
		return 3
	case "error":
		return 2
	case "warn":
		return 1
	default:
		return 0
	}
}

func tokenizeLog(line string) []string {
	stripped := strings.TrimSpace(stampRE.ReplaceAllString(line, ""))
	if stripped == "" {
		return nil
	}
	raw := strings.Fields(stripped)
	if len(raw) > 32 {
		raw = raw[:32]
	}
	out := make([]string, len(raw))
	for i, tok := range raw {
		if variableRE.MatchString(tok) {
			out[i] = "#"
		} else {
			out[i] = tok
		}
	}
	return out
}

func (d *drainTree) add(lineNo int, rawLine string, ts time.Time, hasTS bool, lvl string) {
	toks := tokenizeLog(rawLine)
	if len(toks) == 0 {
		return
	}
	n := len(toks)
	cur := d.byLen[n]
	if cur == nil {
		cur = &drainNode{children: map[string]*drainNode{}}
		d.byLen[n] = cur
	}
	steps := min(drainDepth, n)
	for i := 0; i < steps; i++ {
		key := toks[i]
		if key != "#" && len(cur.children) >= drainMaxChildren {
			if _, ok := cur.children[key]; !ok {
				key = "#"
			}
		}
		next := cur.children[key]
		if next == nil {
			next = &drainNode{children: map[string]*drainNode{}}
			cur.children[key] = next
		}
		cur = next
	}

	var best *drainCluster
	bestSim := -1.0
	for _, cl := range cur.clusters {
		if len(cl.tokens) != n {
			continue
		}
		matches := 0
		for i := range toks {
			if cl.tokens[i] == toks[i] {
				matches++
			}
		}
		sim := float64(matches) / float64(n)
		if sim >= drainSimThreshold && sim > bestSim {
			best, bestSim = cl, sim
		}
	}

	rank := levelRank(lvl)
	if best == nil {
		if len(d.clusters) >= drainMaxClusters && len(cur.clusters) > 0 {
			best = cur.clusters[0]
		} else {
			cl := &drainCluster{
				tokens:    append([]string(nil), toks...),
				count:     1,
				firstLine: lineNo,
				lastLine:  lineNo,
				maxLevel:  rank,
				sample:    clip(rawLine, 260),
			}
			if hasTS {
				cl.firstAt, cl.lastAt = ts, ts
			}
			cur.clusters = append(cur.clusters, cl)
			d.clusters = append(d.clusters, cl)
			return
		}
	}

	for i := range best.tokens {
		if i < len(toks) && best.tokens[i] != toks[i] {
			best.tokens[i] = "#"
		}
	}
	best.count++
	best.lastLine = lineNo
	if rank > best.maxLevel {
		best.maxLevel = rank
		best.sample = clip(rawLine, 260)
	}
	if hasTS {
		if best.firstAt.IsZero() || ts.Before(best.firstAt) {
			best.firstAt = ts
		}
		if ts.After(best.lastAt) {
			best.lastAt = ts
		}
	}
}

func (c *drainCluster) template() string {
	return clip(strings.Join(c.tokens, " "), 200)
}

func (c *drainCluster) entry(includeSample bool) map[string]any {
	m := map[string]any{
		"template":   c.template(),
		"count":      c.count,
		"first_line": c.firstLine,
		"last_line":  c.lastLine,
	}
	if !c.firstAt.IsZero() {
		m["first_at"] = c.firstAt.Format(time.RFC3339)
		m["last_at"] = c.lastAt.Format(time.RFC3339)
	}
	if includeSample {
		m["sample"] = c.sample
	}
	return m
}

// ---------- time-series metric anomaly & gap summary (§9.1 #1) ----------

type tsPoint struct {
	t time.Time
	v float64
}

// summarizeMetricSeries detects Prometheus matrix responses
// (data.result[].values) or arrays of {t/ts/timestamp, v/value} samples and
// computes baseline statistics, change/anomaly windows, and sampling gaps.
//
// When baseline variance is zero, samples are fewer than minBaselineSamples,
// or timestamps are incomparable, it explicitly marks insufficient_baseline
// and never emits a fabricated z-score (§9.1).
func summarizeMetricSeries(v any) map[string]any {
	series := extractSeries(v)
	if len(series) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, min(len(series), 6))
	for idx, s := range series {
		if idx >= 6 {
			break
		}
		out = append(out, analyzeOneSeries(s.name, s.pts))
	}
	return map[string]any{
		"series_count": len(series),
		"series":       out,
	}
}

type namedSeries struct {
	name string
	pts  []tsPoint
}

func extractSeries(v any) []namedSeries {
	switch x := v.(type) {
	case map[string]any:
		// Prometheus query_range matrix: {"data":{"result":[{"metric":{...},"values":[[ts,"val"],...]}]}}
		if data, ok := x["data"].(map[string]any); ok {
			if res, ok := data["result"].([]any); ok {
				return extractPromMatrix(res)
			}
		}
		if samples, ok := x["samples"].([]any); ok {
			if pts := extractSampleObjects(samples); len(pts) >= 2 {
				return []namedSeries{{name: "samples", pts: pts}}
			}
		}
	case []any:
		if pts := extractSampleObjects(x); len(pts) >= 2 {
			return []namedSeries{{name: "samples", pts: pts}}
		}
	}
	return nil
}

func extractPromMatrix(res []any) []namedSeries {
	var out []namedSeries
	for i, item := range res {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		vals, ok := m["values"].([]any)
		if !ok || len(vals) == 0 {
			continue
		}
		var pts []tsPoint
		for _, pair := range vals {
			arr, ok := pair.([]any)
			if !ok || len(arr) != 2 {
				continue
			}
			tsSec, ok1 := asFloat(arr[0])
			val, ok2 := asFloat(arr[1])
			if !ok1 || !ok2 || math.IsNaN(val) || math.IsInf(val, 0) {
				continue
			}
			sec, frac := math.Modf(tsSec)
			pts = append(pts, tsPoint{t: time.Unix(int64(sec), int64(frac*1e9)).UTC(), v: val})
		}
		if len(pts) == 0 {
			continue
		}
		name := fmt.Sprintf("series_%d", i)
		if labels, ok := m["metric"].(map[string]any); ok && len(labels) > 0 {
			keys := make([]string, 0, len(labels))
			for k := range labels {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			parts := make([]string, 0, min(len(keys), 4))
			for _, k := range keys {
				if len(parts) >= 4 {
					break
				}
				parts = append(parts, fmt.Sprintf("%s=%v", k, labels[k]))
			}
			name = strings.Join(parts, ",")
		}
		out = append(out, namedSeries{name: clip(name, 120), pts: pts})
	}
	return out
}

func extractSampleObjects(arr []any) []tsPoint {
	var pts []tsPoint
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		var ts time.Time
		hasT := false
		for _, tk := range []string{"t", "ts", "timestamp", "time"} {
			raw, exists := m[tk]
			if !exists {
				continue
			}
			switch tv := raw.(type) {
			case string:
				if parsed, err := time.Parse(time.RFC3339Nano, tv); err == nil {
					ts, hasT = parsed.UTC(), true
				}
			case float64:
				sec, frac := math.Modf(tv)
				ts, hasT = time.Unix(int64(sec), int64(frac*1e9)).UTC(), true
			}
			if hasT {
				break
			}
		}
		var val float64
		hasV := false
		for _, vk := range []string{"v", "value"} {
			if raw, exists := m[vk]; exists {
				if f, ok := asFloat(raw); ok && !math.IsNaN(f) && !math.IsInf(f, 0) {
					val, hasV = f, true
					break
				}
			}
		}
		if hasT && hasV {
			pts = append(pts, tsPoint{t: ts, v: val})
		}
	}
	return pts
}

func asFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case string:
		f, err := strconv.ParseFloat(x, 64)
		return f, err == nil
	}
	return 0, false
}

const minBaselineSamples = 5

func analyzeOneSeries(name string, raw []tsPoint) map[string]any {
	pts := append([]tsPoint(nil), raw...)
	sort.Slice(pts, func(i, j int) bool { return pts[i].t.Before(pts[j].t) })
	res := map[string]any{
		"name":    name,
		"samples": len(pts),
	}
	if len(pts) == 0 {
		res["insufficient_baseline"] = "no_samples"
		return res
	}
	res["window"] = map[string]string{
		"from": pts[0].t.Format(time.RFC3339),
		"to":   pts[len(pts)-1].t.Format(time.RFC3339),
	}

	// Detect sampling gaps (> 2.5x median step).
	var steps []time.Duration
	for i := 1; i < len(pts); i++ {
		if d := pts[i].t.Sub(pts[i-1].t); d > 0 {
			steps = append(steps, d)
		}
	}
	var gaps []map[string]any
	if len(steps) > 0 {
		sortedSteps := append([]time.Duration(nil), steps...)
		sort.Slice(sortedSteps, func(i, j int) bool { return sortedSteps[i] < sortedSteps[j] })
		medianStep := sortedSteps[len(sortedSteps)/2]
		if medianStep > 0 {
			threshold := time.Duration(float64(medianStep) * 2.5)
			for i := 1; i < len(pts); i++ {
				if d := pts[i].t.Sub(pts[i-1].t); d > threshold && len(gaps) < 4 {
					gaps = append(gaps, map[string]any{
						"from":    pts[i-1].t.Format(time.RFC3339),
						"to":      pts[i].t.Format(time.RFC3339),
						"seconds": round(d.Seconds()),
					})
				}
			}
		}
	}
	if len(gaps) > 0 {
		res["missing_gaps"] = gaps
	}

	if len(pts) < minBaselineSamples*2 {
		res["insufficient_baseline"] = "too_few_samples"
		return res
	}
	if !pts[len(pts)-1].t.After(pts[0].t) {
		res["insufficient_baseline"] = "incomparable_window"
		return res
	}

	baseCount := max(minBaselineSamples, len(pts)/2)
	base := pts[:baseCount]
	var sum float64
	lo, hi := base[0].v, base[0].v
	for _, p := range base {
		sum += p.v
		lo = math.Min(lo, p.v)
		hi = math.Max(hi, p.v)
	}
	mean := sum / float64(len(base))
	var sq float64
	for _, p := range base {
		diff := p.v - mean
		sq += diff * diff
	}
	variance := sq / float64(len(base))
	res["baseline"] = map[string]any{
		"samples": len(base),
		"mean":    round(mean),
		"min":     round(lo),
		"max":     round(hi),
	}

	if variance <= 1e-12 {
		// Zero baseline variance (§9.1): explicitly mark insufficient_baseline
		// and never emit a fake z-score; still report absolute shift if any.
		res["insufficient_baseline"] = "zero_baseline_variance"
		var changeStart, changeEnd time.Time
		peakDelta := 0.0
		changed := 0
		for _, p := range pts[baseCount:] {
			delta := p.v - mean
			if math.Abs(delta) > 1e-9 {
				changed++
				if changeStart.IsZero() {
					changeStart = p.t
				}
				changeEnd = p.t
				if math.Abs(delta) > math.Abs(peakDelta) {
					peakDelta = delta
				}
			}
		}
		if changed > 0 {
			res["change_window"] = map[string]any{
				"from":       changeStart.Format(time.RFC3339),
				"to":         changeEnd.Format(time.RFC3339),
				"points":     changed,
				"peak_delta": round(peakDelta),
			}
		}
		return res
	}

	stddev := math.Sqrt(variance)
	var anomStart, anomEnd time.Time
	peakZ := 0.0
	peakVal := 0.0
	anomCount := 0
	for _, p := range pts[baseCount:] {
		z := (p.v - mean) / stddev
		if math.Abs(z) >= 3.0 {
			anomCount++
			if anomStart.IsZero() {
				anomStart = p.t
			}
			anomEnd = p.t
			if math.Abs(z) > math.Abs(peakZ) {
				peakZ = z
				peakVal = p.v
			}
		}
	}
	res["baseline"].(map[string]any)["stddev"] = round(stddev)
	if anomCount > 0 {
		res["change_window"] = map[string]any{
			"from":       anomStart.Format(time.RFC3339),
			"to":         anomEnd.Format(time.RFC3339),
			"points":     anomCount,
			"peak_value": round(peakVal),
			"peak_z":     round(peakZ),
		}
	}
	return res
}
