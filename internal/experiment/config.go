// Package experiment runs bounded, operator-pinned lifecycle comparisons.
package experiment

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"strings"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/outcome"
)

type Variant struct {
	Value  string   `json:"value"`
	Digest string   `json:"digest"`
	URLs   []string `json:"urls"`
}

type Config struct {
	Tenant      string    `json:"tenant"`
	Actor       string    `json:"actor"`
	Environment string    `json:"environment"`
	Subject     string    `json:"subject"`
	Target      string    `json:"target"`
	TargetUID   string    `json:"target_uid"`
	Field       string    `json:"field"`
	Objective   string    `json:"objective"`
	Measure     string    `json:"measure,omitempty"`
	ReviewStage string    `json:"review_stage"`
	Metrics     string    `json:"metrics"`
	Query       string    `json:"query"`
	Canary      string    `json:"canary"`
	Path        string    `json:"path"`
	Expected    string    `json:"expected"`
	Samples     int       `json:"samples"`
	Variants    []Variant `json:"variants"`
}

var digest = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
var identifier = regexp.MustCompile(`^[a-zA-Z0-9._:/@+\[\]-]{1,256}$`)
var errInvalid = errors.New("invalid experiment contract")

func decode(b []byte, v any) error {
	if domain.CheckDecisionJSON(b) != nil {
		return errInvalid
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil {
		return errInvalid
	}
	return nil
}

func Parse(b []byte) (Config, error) {
	var c Config
	if decode(b, &c) != nil || !c.valid() {
		return Config{}, errInvalid
	}
	return c, nil
}

func (c Config) valid() bool {
	if len(c.Variants) != 3 || c.Samples < 20 || c.Samples > 256 || !digest.MatchString(c.Expected) || strings.TrimSpace(c.Query) == "" || len(c.Query) > 4096 ||
		(c.Measure != "" && c.Measure != outcome.LatencyP95Seconds && c.Measure != outcome.RequestsPerSecond) {
		return false
	}
	for _, v := range []string{c.Tenant, c.Actor, c.Subject, c.Target, c.TargetUID, c.Objective, c.Field, c.ReviewStage} {
		if !identifier.MatchString(v) {
			return false
		}
	}
	if c.Environment != "" && !identifier.MatchString(c.Environment) {
		return false
	}
	if !strings.HasPrefix(c.Path, "/") || strings.Contains(c.Path, "//") || strings.Contains(c.Path, "..") || strings.ContainsAny(c.Path, "?#%\\") || !identifier.MatchString(c.Path) {
		return false
	}
	hosts := map[string]bool{}
	add := func(origin string) bool {
		u, err := url.Parse(origin)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || origin != "https://"+u.Host || len(origin) > 512 {
			return false
		}
		h := strings.ToLower(strings.TrimSuffix(u.Host, ":443"))
		if hosts[h] {
			return false
		}
		hosts[h] = true
		return true
	}
	if !add(c.Metrics) || !add(c.Canary) {
		return false
	}
	values, hashes := map[string]bool{}, map[string]bool{}
	for _, v := range c.Variants {
		if !identifier.MatchString(v.Value) || !digest.MatchString(v.Digest) || values[v.Value] || hashes[v.Digest] || len(v.URLs) != 2 || !add(v.URLs[0]) || !add(v.URLs[1]) {
			return false
		}
		values[v.Value], hashes[v.Digest] = true, true
	}
	return true
}

func (c Config) diff(i int) action.FieldDiff {
	return action.FieldDiff{Field: c.Field, Before: c.Variants[i].Value, After: c.Variants[i+1].Value}
}
