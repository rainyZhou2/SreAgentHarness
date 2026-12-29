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
	"go-sre-harness/internal/workbench/forkinput"
)

type ForkReport struct {
	Inference     *ForkInference `json:"inference,omitempty"`
	SchemaVersion int            `json:"schema_version"`
	ThroughStatus string         `json:"through_status,omitempty"`
	OtherStatus   string         `json:"other_status,omitempty"`
	Run           string         `json:"sandbox_run"`
	Source        string         `json:"recording"`
	Against       string         `json:"against,omitempty"`
	Through       int64          `json:"through_step"`
	Calls         []CallDiff     `json:"calls"`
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
	Window          string `json:"window"`
	OtherWindow     string `json:"other_window,omitempty"`
	OtherOutcome    string `json:"other_outcome,omitempty"`
	Presence        string `json:"presence"`
}

var safeToolField = regexp.MustCompile("^[a-zA-Z0-9_.+-]{1,128}$")

type forkCall struct {
	step                                 int64
	tool, version, target                string
	args, output                         string
	status, outcome, window, trust, note string
}

type forkPrefix struct {
	version int
	status  string
	calls   []forkCall
}

func committedCalls(raw []byte, expected string, through int64) (forkPrefix, error) {
	var header struct {
		Version int `json:"schema_version"`
	}
	if through < 0 || len(raw) > 16<<20 || cpkit.HashBytes(raw) != expected || json.Unmarshal(raw, &header) != nil {
		return forkPrefix{}, errors.New("invalid step or recording digest")
	}
	prefix := forkPrefix{version: header.Version}
	if header.Version == forkinput.SchemaVersion {
		r, err := forkinput.Decode(raw)
		if err != nil {
			return forkPrefix{}, err
		}
		if through != r.ThroughStep {
			return forkPrefix{}, errors.New("expected the exported committed step")
		}
		prefix.status = r.ThroughStatus
		for _, c := range r.Calls {
			if c.StepSeq == through {
				prefix.status = c.Status
			}
			prefix.calls = append(prefix.calls, forkCall{
				step: c.StepSeq, tool: c.ToolHash, version: c.VersionHash, args: c.ArgsHash, output: c.OutputHash,
				status: c.Status, outcome: c.Outcome, window: firstNonEmpty(c.Window, "unknown"),
			})
		}
		return prefix, nil
	}
	if header.Version != 2 || !forkinput.ValidLegacyFields(raw) {
		return forkPrefix{}, errors.New("ambiguous or invalid v2 recording")
	}
	var recording eval.Recording
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&recording); err != nil || recording.SchemaVersion != 2 || recording.InvalidReason != "" || len(recording.Calls) > 50000 {
		return forkPrefix{}, errors.New("invalid recording")
	}
	var last int64
	for _, c := range recording.Calls {
		if c.StepSeq <= 0 || c.StepSeq < last {
			return forkPrefix{}, errors.New("missing or unordered committed step sequence")
		}
		last = c.StepSeq
		if c.StepSeq > through {
			continue
		}
		if !safeToolField.MatchString(c.Tool) || !safeToolField.MatchString(c.Version) || !json.Valid(c.Args) || !safeToolField.MatchString(c.Outcome) || c.Outcome == "ok" && !json.Valid(c.Output) {
			return forkPrefix{}, fmt.Errorf("step %d: missing tool version, arguments or recorded outcome", c.StepSeq)
		}
		row := forkCall{step: c.StepSeq, tool: c.Tool, version: c.Version, target: c.Target, trust: c.Trust, note: c.Note, outcome: c.Outcome, window: "unknown"}
		var fields map[string]any
		args := json.NewDecoder(bytes.NewReader(c.Args))
		args.UseNumber()
		if args.Decode(&fields) == nil {
			row.window = forkinput.Window(fields)
		}
		var err error
		row.args, err = cpkit.Hash(c.Args)
		if err == nil && len(c.Output) != 0 {
			row.output, err = cpkit.Hash(c.Output)
		}
		if err != nil {
			return forkPrefix{}, fmt.Errorf("step %d: invalid argument or output", c.StepSeq)
		}
		prefix.calls = append(prefix.calls, row)
	}
	if len(prefix.calls) == 0 || prefix.calls[len(prefix.calls)-1].step != through {
		return forkPrefix{}, errors.New("cutoff is not a recorded tool step")
	}
	return prefix, nil
}

func ForkRecording(raw []byte, digest string, through int64, other []byte, against string) (ForkReport, error) {
	source, err := committedCalls(raw, digest, through)
	if err != nil {
		return ForkReport{}, err
	}
	report := ForkReport{Run: cpkit.NewID(), Source: digest, Against: against, Through: through, SchemaVersion: source.version, ThroughStatus: source.status, Calls: []CallDiff{}}
	left, right := source.calls, source.calls
	if other != nil || against != "" {
		candidate, err := committedCalls(other, against, through)
		if err != nil {
			return ForkReport{}, err
		}
		if candidate.version != source.version {
			return ForkReport{}, errors.New("cannot compare different recording schemas")
		}
		right, report.OtherStatus = candidate.calls, candidate.status
	}
	for len(left) > 0 || len(right) > 0 {
		var a, b forkCall
		if len(left) > 0 {
			a = left[0]
		}
		if len(right) > 0 {
			b = right[0]
		}
		d := CallDiff{Presence: "both", Part: 1}
		switch {
		case len(right) == 0 || len(left) > 0 && a.step < b.step:
			d.Presence, d.Changed = "removed", true
			left = left[1:]
		case len(left) == 0 || b.step < a.step:
			a = b
			d.Presence, d.Changed = "added", true
			right = right[1:]
		default:
			d.ContractChanged = a.tool != b.tool || a.version != b.version || a.target != b.target
			d.ArgsChanged = a.args != b.args || a.window != b.window
			d.OutputChanged = a.status != b.status || a.outcome != b.outcome || a.trust != b.trust || a.note != b.note || a.output != b.output
			d.Changed = d.ContractChanged || d.ArgsChanged || d.OutputChanged
			if against != "" {
				d.OtherOutcome, d.OtherWindow = b.outcome, b.window
			}
			left, right = left[1:], right[1:]
		}
		d.Step, d.Tool, d.Version, d.Outcome, d.Window = a.step, a.tool, a.version, a.outcome, a.window
		if n := len(report.Calls); n > 0 && report.Calls[n-1].Step == d.Step {
			d.Part = report.Calls[n-1].Part + 1
		}
		report.Calls = append(report.Calls, d)
	}
	if report.SchemaVersion == forkinput.SchemaVersion {
		report.aliasCalls()
	}
	return report, nil
}

func (r *ForkReport) aliasCalls() {
	tools, versions := map[string]string{}, map[string]string{}
	for i := range r.Calls {
		c := &r.Calls[i]
		if tools[c.Tool] == "" {
			tools[c.Tool] = fmt.Sprintf("tool-%d", len(tools)+1)
		}
		if versions[c.Version] == "" {
			versions[c.Version] = fmt.Sprintf("version-%d", len(versions)+1)
		}
		c.Tool, c.Version = tools[c.Tool], versions[c.Version]
	}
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
<title>工具回放与分叉</title>
<style>body{font:16px/1.6 system-ui;background:#f4f7fa;color:#10293d;max-width:1050px;margin:4rem auto;padding:1rem}main{background:white;border:1px solid #d9e3eb;border-radius:12px;padding:24px}summary{cursor:pointer;padding:12px;border-bottom:1px solid #dee5ec}details[open]{background:#edf5ff}p{padding-left:12px}small{color:#47647a;overflow-wrap:anywhere}strong{color:#913e03}</style>
<main><small>{{if .Inference}}本机模型分叉{{else}}离线回放{{end}} · {{.Run}}</small><h1>工具调用与差异</h1>
<small>来源 {{.Source}}{{if .Against}}<br>对照 {{.Against}}{{end}}</small>
<p>截至第 {{.Through}} 步 {{.ThroughStatus}}{{if .OtherStatus}}（对照 {{.OtherStatus}}）{{end}}，共 {{len .Calls}} 次调用。展开查看记录，参数和响应正文已隐藏。</p>
{{with .Inference}}<h2>只读诊断建议</h2>
<p>{{.Model}} · {{.State}} · {{if .Failure}}<strong>{{.Failure}}</strong>{{else}}{{.Decision}}{{end}}</p>
<p>{{with .Usage}}输入 {{.InputTokens}}，缓存 {{.CachedInputTokens}}，输出 {{.OutputTokens}} token{{else}}用量未知{{end}}。费用未知。未执行工具或写入经验。</p>
<small>输入摘要 {{.InputHash}}{{if .ResponseHash}}<br>响应摘要 {{.ResponseHash}}{{end}}</small>{{end}}
{{range .Calls}}<details><summary>{{.Step}}.{{.Part}}　{{.Tool}} · {{.Version}}　{{.Outcome}}{{if .Changed}}　<strong>有差异</strong>{{end}}</summary>
<p>{{if eq .Presence "added"}}对照新增{{else if eq .Presence "removed"}}对照缺失{{else if .Changed}}{{if .ContractChanged}}工具、版本或目标变化　{{end}}{{if .ArgsChanged}}参数变化　{{end}}{{if .OutputChanged}}响应变化{{end}}{{else}}已读取录制结果{{end}}{{if eq .Window "missing"}}　缺失时间窗{{else if eq .Window "unknown"}}　时间窗未核实{{end}}{{if .OtherWindow}}　对照时间窗 {{.OtherWindow}}，结果 {{.OtherOutcome}}{{end}}</p></details>{{end}}</main></html>`
