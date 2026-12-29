package kernel

import (
	"regexp"
	"strings"
)

var obsRefRe = regexp.MustCompile(`obs:step\d+(?:\.\d+)?`)

// A reference in prose or inside a payload cannot stand in for an observation.
// Preserve old cited prose only when it exactly matches a historical line.
func checkCompactionRows(raw, digest string) (string, int) {
	lines := strings.Split(digest, "\n")
	exact := make(map[string]int)
	records := make(map[string]int)
	for i, line := range lines {
		row := strings.TrimPrefix(strings.TrimSpace(line), "- ")
		ref := obsRefRe.FindString(row)
		if ref == "" {
			continue
		}
		exact[row] = i
		if strings.HasPrefix(row, ref+" ") && strings.Contains(row, " → ") {
			records[ref] = i
		}
	}

	seen := make([]bool, len(lines))
	var kept []string
	rejected := 0
	for _, line := range strings.Split(raw, "\n") {
		row := strings.TrimPrefix(strings.TrimSpace(line), "- ")
		if row == "" {
			continue
		}
		i, ok := exact[row]
		if !ok {
			ref, _, _ := strings.Cut(row, " ")
			i, ok = records[ref]
			ok = ok && extractiveRow(row, strings.TrimPrefix(lines[i], "- "))
		}
		if !ok || seen[i] {
			rejected++
			continue
		}
		seen[i] = true
		kept = append(kept, strings.TrimSpace(line))
	}

	var missing []string
	for i, line := range lines {
		if !seen[i] && obsRefRe.MatchString(line) {
			missing = append(missing, line)
		}
	}
	if len(missing) > 0 {
		kept = append(kept, "Omitted from the summary (kept verbatim so they stay citable):")
		kept = append(kept, missing...)
	}
	return strings.Join(kept, "\n"), rejected
}

// Only repeated routine samples may be removed from a cited record.
func extractiveRow(row, original string) bool {
	if row == original {
		return true
	}
	head, rest, ok := strings.Cut(original, " → ok: ")
	if !ok {
		return false
	}
	body, ok := strings.CutPrefix(row, head+" → ok: ")
	if !ok || body == "" {
		return false
	}
	want := strings.Split(body, " | ")
	samples := strings.Split(rest, " | ")
	retained := make(map[string]bool, len(want))
	for _, sample := range want {
		retained[sample] = true
	}
	for _, sample := range samples {
		if len(want) > 0 && sample == want[0] {
			want = want[1:]
			continue
		}
		if sample != "[…]" && (!retained[sample] || alertRe.MatchString(sample)) {
			return false
		}
	}
	return len(want) == 0
}
