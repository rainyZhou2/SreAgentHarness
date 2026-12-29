package workbench

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
)

type FreezePolicy struct {
	Cutoff   time.Time      `json:"cutoff"`
	Lookback cpkit.Duration `json:"lookback"`
	Embargo  cpkit.Duration `json:"embargo"`
	Tools    string         `json:"tools_digest"`
	Labels   string         `json:"labels_digest"`
	Scoring  string         `json:"scoring_digest"`
}

type frozenDataset struct {
	Version     int               `json:"version"`
	Digest      string            `json:"corpus_digest"`
	Policy      FreezePolicy      `json:"policy"`
	Train       int               `json:"train"`
	Quarantined int               `json:"quarantined"`
	Holdout     map[string]string `json:"holdout"`
}

func incidentGroups(cases []Case) ([]int, error) {
	parents := make([]int, len(cases))
	refs := make(map[string]int)
	find := func(i int) int {
		for parents[i] != i {
			parents[i] = parents[parents[i]]
			i = parents[i]
		}
		return i
	}
	for i, c := range cases {
		parents[i] = i
		keys := []string{"batch:" + caseBatchKey(c)}
		if c.Metadata != nil {
			if len(c.Metadata.Related) > 64 {
				return nil, invalid("too many incident links")
			}
			for _, key := range c.Metadata.Related {
				kind, id, ok := strings.Cut(key, ":")
				if !ok || len(key) > 256 || id == "" || strings.TrimSpace(id) != id || !slices.Contains([]string{"work", "change", "request", "injection", "duplicate"}, kind) {
					return nil, invalid("invalid incident link")
				}
				keys = append(keys, key)
			}
		}
		for _, key := range keys {
			if first, ok := refs[key]; ok {
				a, b := find(first), find(i)
				parents[max(a, b)] = min(a, b)
			} else {
				refs[key] = i
			}
		}
	}
	for i := range parents {
		parents[i] = find(i)
	}
	return parents, nil
}

var digestFormat = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

func (p FreezePolicy) valid() bool {
	return !p.Cutoff.IsZero() && p.Lookback > 0 && p.Embargo >= p.Lookback && digestFormat.MatchString(p.Tools) && digestFormat.MatchString(p.Labels) && digestFormat.MatchString(p.Scoring)
}

func freezeCases(cases []Case, p FreezePolicy) (f frozenDataset, err error) {
	if !p.valid() || len(cases) == 0 || len(cases) > 10000 {
		return f, invalid("invalid freeze policy or corpus size")
	}
	cases = slices.Clone(cases)
	slices.SortFunc(cases, func(a, b Case) int { return strings.Compare(a.Name, b.Name) })
	groups, err := incidentGroups(cases)
	if err != nil {
		return f, err
	}
	members := map[int][]string{}
	train, held := map[int]bool{}, map[int]bool{}
	for i, c := range cases {
		m := c.Metadata
		if c.Name == "" || len(c.Name) > 256 || strings.TrimSpace(c.Name) != c.Name || i > 0 && cases[i-1].Name == c.Name || c.Start.IsZero() || m == nil || strings.TrimSpace(m.IncidentBatch) == "" || m.IncidentEnd == nil || m.IncidentEnd.Before(c.Start) || m.EvidenceCutoff == nil || *m.EvidenceCutoff < 0 || c.Start.Add(m.EvidenceCutoff.D()).After(*m.IncidentEnd) {
			return f, invalid("unique case, batch, incident interval and evidence cutoff required")
		}
		g := groups[i]
		if len(members[g]) == 0 {
			train[g], held[g] = true, true
		}
		members[g] = append(members[g], c.Name)
		train[g] = train[g] && m.IncidentEnd.Before(p.Cutoff)
		held[g] = held[g] && c.Start.After(p.Cutoff.Add(p.Embargo.D()))
	}
	f = frozenDataset{Version: 1, Policy: p, Holdout: map[string]string{}}
	for group, names := range members {
		switch {
		case train[group]:
			f.Train += len(names)
		case held[group]:
			id, err := cpkit.Hash(names)
			if err != nil {
				return f, err
			}
			for _, name := range names {
				f.Holdout[name] = id
			}
		default:
			f.Quarantined += len(names)
		}
	}
	if len(f.Holdout) == 0 || len(f.Holdout) > 5000 {
		return f, invalid("invalid holdout size")
	}
	raw, err := json.Marshal(cases)
	if err != nil {
		return f, err
	}
	f.Digest = cpkit.HashBytes(raw)
	return f, nil
}

func (f frozenDataset) encode() ([]byte, error) {
	var b bytes.Buffer
	err := json.NewEncoder(&b).Encode(f)
	return b.Bytes(), err
}

func (f frozenDataset) write(path string) (string, error) {
	raw, err := f.encode()
	if err != nil {
		return "", err
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", err
	}
	_, err = file.Write(raw)
	if err = errors.Join(err, file.Sync(), file.Close()); err != nil {
		return "", err
	}
	return cpkit.HashBytes(raw), nil
}

func FreezeDataset(cases []Case, policyPath, out string) (string, error) {
	var policy FreezePolicy
	if err := readTrialFile(policyPath, &policy); err != nil {
		return "", err
	}
	f, err := freezeCases(cases, policy)
	if err != nil {
		return "", err
	}
	return f.write(out)
}

func bindDataset(m trialManifest, path string) error {
	if path == "" && m.Dataset == "" {
		return nil
	}
	if path == "" || m.Dataset == "" {
		return invalid("both dataset index and digest required")
	}
	raw, err := trialBytes(path)
	if err != nil {
		return err
	}
	var f frozenDataset
	if m.Dataset != cpkit.HashBytes(raw) || json.Unmarshal(raw, &f) != nil || f.Version != 1 || !f.Policy.valid() || !digestFormat.MatchString(f.Digest) || f.Train < 0 || f.Quarantined < 0 || len(f.Holdout) == 0 {
		return invalid("invalid or changed dataset")
	}
	expected, err := f.encode()
	if err != nil || !bytes.Equal(expected, raw) {
		return invalid("noncanonical freeze index")
	}
	seen := map[string]bool{}
	for _, t := range m.Trials {
		if !digestFormat.MatchString(t.Group) || f.Holdout[t.Case] != t.Group {
			return invalid("case outside sealed incident group")
		}
		seen[t.Case] = true
	}
	if len(seen) != len(f.Holdout) {
		return invalid("incomplete holdout")
	}
	return nil
}
