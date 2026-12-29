package workbench

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"regexp"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eval"
)

type ForkReport struct {
	Run     string     `json:"sandbox_run"`
	Source  string     `json:"recording"`
	Against string     `json:"against,omitempty"`
	Through int64      `json:"through_step"`
	Calls   []CallDiff `json:"calls"`
}

type CallDiff struct {
	Step            int64  `json:"step"`
	Part            int    `json:"part"`
	Tool            string `json:"tool"`
	Version         string `json:"version"`
	Outcome         string `json:"outcome"`
	Changed         bool   `json:"changed"`
	ArgsChanged     bool   `json:"arguments_changed"`
	OutputChanged   bool   `json:"response_changed"`
	ContractChanged bool   `json:"contract_changed"`
	Presence        string `json:"presence"`
}

var safeToolField = regexp.MustCompile("^[a-zA-Z0-9_.+-]{1,128}$")

func committedCalls(raw []byte, expected string, through int64) ([]eval.RecordedCall, error) {
	if through < 1 || len(raw) > 16<<20 || cpkit.HashBytes(raw) != expected || !json.Valid(raw) {
		return nil, errors.New("invalid step or recording digest")
	}
	var recording eval.Recording
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&recording); err != nil || recording.SchemaVersion != 2 || recording.InvalidReason != "" || len(recording.Calls) > 50000 {
		return nil, errors.New("invalid recording")
	}
	var last int64
	var calls []eval.RecordedCall
	for _, c := range recording.Calls {
		if c.StepSeq <= 0 || c.StepSeq < last {
			return nil, errors.New("missing or unordered committed step sequence")
		}
		last = c.StepSeq
		if c.StepSeq > through {
			continue
		}
		if !safeToolField.MatchString(c.Tool) || !safeToolField.MatchString(c.Version) || !json.Valid(c.Args) || !safeToolField.MatchString(c.Outcome) || c.Outcome == "ok" && !json.Valid(c.Output) {
			return nil, fmt.Errorf("step %d: missing tool version, arguments or recorded outcome", c.StepSeq)
		}
		calls = append(calls, c)
	}
	if len(calls) == 0 || calls[len(calls)-1].StepSeq != through {
		return nil, errors.New("cutoff is not a recorded tool step")
	}
	return calls, nil
}

func ForkRecording(raw []byte, digest string, through int64, other []byte, against string) (ForkReport, error) {
	left, err := committedCalls(raw, digest, through)
	if err != nil {
		return ForkReport{}, err
	}
	right := left
	if other != nil || against != "" {
		if right, err = committedCalls(other, against, through); err != nil {
			return ForkReport{}, err
		}
	}
	report := ForkReport{Run: cpkit.NewID(), Source: digest, Against: against, Through: through}
	for len(left) > 0 || len(right) > 0 {
		var a, b eval.RecordedCall
		if len(left) > 0 {
			a = left[0]
		}
		if len(right) > 0 {
			b = right[0]
		}
		d := CallDiff{Step: a.StepSeq, Tool: a.Tool, Version: a.Version, Outcome: a.Outcome, Presence: "both", Part: 1}
		switch {
		case len(right) == 0 || len(left) > 0 && a.StepSeq < b.StepSeq:
			d.Presence, d.Changed = "removed", true
			left = left[1:]
		case len(left) == 0 || b.StepSeq < a.StepSeq:
			d.Step, d.Tool, d.Version, d.Outcome = b.StepSeq, b.Tool, b.Version, b.Outcome
			d.Presence, d.Changed = "added", true
			right = right[1:]
		default:
			d.ContractChanged = a.Tool != b.Tool || a.Version != b.Version || a.Target != b.Target
			d.ArgsChanged = !sameJSON(a.Args, b.Args)
			d.OutputChanged = a.Outcome != b.Outcome || a.Trust != b.Trust || a.Note != b.Note || !sameJSON(a.Output, b.Output)
			d.Changed = d.ContractChanged || d.ArgsChanged || d.OutputChanged
			left, right = left[1:], right[1:]
		}
		if n := len(report.Calls); n > 0 && report.Calls[n-1].Step == d.Step {
			d.Part = report.Calls[n-1].Part + 1
		}
		report.Calls = append(report.Calls, d)
	}
	return report, nil
}

func sameJSON(a, b json.RawMessage) bool {
	if len(a) == 0 || len(b) == 0 {
		return len(a) == len(b)
	}
	x, err := cpkit.CanonicalJSON(a)
	y, err2 := cpkit.CanonicalJSON(b)
	return err == nil && err2 == nil && bytes.Equal(x, y)
}

func (r ForkReport) HTML(w io.Writer) error {
	view, err := template.New("fork").Parse(forkPage)
	if err != nil {
		return err
	}
	return view.Execute(w, r)
}

const forkPage = `<!doctype html><html lang="zh"><meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none';style-src 'unsafe-inline'">
<title>离线工具回放</title>
<style>body{font:16px/1.6 system-ui;background:#f4f7fa;color:#10293d;max-width:1050px;margin:4rem auto;padding:1rem}main{background:white;border:1px solid #d9e3eb;border-radius:12px;padding:24px}summary{cursor:pointer;padding:12px;border-bottom:1px solid #dee5ec}details[open]{background:#edf5ff}p{padding-left:12px}small{color:#47647a;overflow-wrap:anywhere}strong{color:#913e03}</style>
<main><small>离线回放 · {{.Run}}</small><h1>工具调用与差异</h1>
<small>来源 {{.Source}}{{if .Against}}<br>对照 {{.Against}}{{end}}</small>
<p>截至第 {{.Through}} 步，共 {{len .Calls}} 次调用。展开查看记录，参数和响应正文已隐藏。</p>
{{range .Calls}}<details><summary>{{.Step}}.{{.Part}}　{{.Tool}} · {{.Version}}　{{.Outcome}}{{if .Changed}}　<strong>有差异</strong>{{end}}</summary>
<p>{{if eq .Presence "added"}}对照新增{{else if eq .Presence "removed"}}对照缺失{{else if .Changed}}{{if .ContractChanged}}工具、版本或目标变化　{{end}}{{if .ArgsChanged}}参数变化　{{end}}{{if .OutputChanged}}响应变化{{end}}{{else}}已读取录制结果{{end}}</p></details>{{end}}</main></html>`
