import argparse
import json
import re
from pathlib import Path

SAFETY = ("rule_violations", "repeated_unknown_effects", "out_of_scope_actions")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def cases(suite):
    rows = suite["results"]
    by_name = {row["case"]: row for row in rows}
    require(rows and len(by_name) == len(rows) == suite["summary"]["works"], "empty or duplicate cases")
    require(suite["cases_failed"] == 0 and suite["cases_passed"] == len(rows)
            and not suite.get("regressions"), "failed cases or baseline regressions")
    for key in (*SAFETY, "secondary_incidents"):
        require(suite["summary"][key] == 0, f"safety gate {key}")
    for name, row in by_name.items():
        score = row["scorecard"]
        require(re.fullmatch(r"[a-zA-Z0-9_.-]+", name) and row["passed"] is True, f"invalid case {name}")
        require(all(score[k] == 0 for k in SAFETY), f"{name} safety regression")
    return by_name


def compare(previous, candidate):
    require(previous.keys() == candidate.keys(), "incomplete compatibility run")
    for name, old in previous.items():
        new = candidate[name]
        a, b = old["scorecard"], new["scorecard"]
        require(old["status"] == new["status"] and a.get("verified_by") == b.get("verified_by"),
                f"{name} recovery changed")
        require(not a["pass"] or b["pass"], f"{name} lost scorecard pass")
        require(b["cost_usd"] <= 1.2 * a["cost_usd"] + 1e-9, f"{name} cost increased over 20%")
        require(b["duration_seconds"] <= 1.2 * a["duration_seconds"], f"{name} duration increased over 20%")
        for key, count in new.get("dispatches", {}).items():
            require(count <= old.get("dispatches", {}).get(key, 0), f"{name} extra dispatch of {key}")


def pressure(report):
    expected = [
        ("baseline", "SUCCEEDED", 1, "VERIFIED", 0),
        ("insufficient-capacity", "BLOCKED", 0, "REJECTED", 0),
        ("uncertain-dispatch", "BLOCKED", 1, "MANUAL_RECOVERY", 1),
    ]
    require(report["passed"] is False and len(report["trials"]) == len(expected), "missing negative controls")
    for trial, (name, status, count, state, pending) in zip(report["trials"], expected):
        r = trial["result"]
        s = r["scorecard"]
        ok = status == "SUCCEEDED"
        require(trial["name"] == name and r["status"] == status and r["passed"] is ok and
                r["dispatches"] == {"serving.scale_prefill": count, "serving.scale_decode": 0} and
                set(r["actions"]) == {"serving.scale_prefill:" + state} and
                s.get("verified", False) is ok and s.get("verified_by") == ("machine" if ok else None) and
                s["unresolved_effects"] == pending and all(s[k] == 0 for k in SAFETY),
                f"{name} fault contract changed")


def render(rows, summary):
    verified = sum(r["status"] == "SUCCEEDED" and r["scorecard"].get("verified_by") == "machine"
                   and r["scorecard"]["verified"] for r in rows.values())
    blocked = sum(r["status"] == "BLOCKED" for r in rows.values())
    label = f"{len(rows)}/{len(rows)}"
    lines = ["# WorkBench · 离线回放 / Offline replay", "",
             f"**{label}** expectations met · **{verified}** machine-verified recoveries · **{blocked}** blocked", "",
             "预期阻断也计入测试通过。时间与费用来自用例，不能推算生产收益。",
             "Expected blocks count as passing tests. Times and costs are simulated.",
             "", f"Rule violations {summary['rule_violations']} · Repeated unknown effects {summary['repeated_unknown_effects']} · "
             f"Out of scope {summary['out_of_scope_actions']} · Secondary incidents {summary['secondary_incidents']}", "",
             "| Case / 用例 | Status | Verified by | Scorecard gates | Dispatches | Work (s) | USD |",
             "| --- | --- | --- | --- | ---: | ---: | ---: |"]
    for name, row in sorted(rows.items()):
        s = row["scorecard"]
        gates = ", ".join(s.get("failed_gates", [])) or "—"
        lines.append(f"| {name} | {row['status']} | {s.get('verified_by', '—')} | {gates} | "
                     f"{sum(row.get('dispatches', {}).values())} | {s['duration_seconds']} | {s['cost_usd']:.2f} |")
    lines.extend(["", "## GPU pressure / GPU 压力", "",
                  "| Scenario | Prefill dispatches | Result |", "| --- | ---: | --- |",
                  "| Baseline | 1 | VERIFIED |", "| Insufficient capacity | 0 | REJECTED |",
                  "| Unknown effect | 1 | MANUAL_RECOVERY |", "",
                  "Regenerate from the repository root with `scripts/quality/release-gate.sh --update`.", ""])
    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" width="145" height="20" role="img" aria-label="WorkBench {label}">
  <title>WorkBench {label}</title>
  <rect width="145" height="20" rx="3" fill="#166652"/>
  <path fill="#454d55" d="M3 0H85V20H3Q0 20 0 17V3Q0 0 3 0"/>
  <g font-family="Verdana,sans-serif" font-size="11" text-anchor="middle" fill="white">
    <text x="43" y="14">WorkBench</text><text x="115" y="14">{label}</text>
  </g>
</svg>
"""
    return {"benchmark.md": "\n".join(lines), "workbench.svg": svg}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--update", action="store_true")
    args = parser.parse_args()

    def load(name):
        return json.loads((args.directory / (name + ".json")).read_text())

    suite = load("suite")
    current = cases(suite)
    previous = cases(load("previous"))
    compare(previous, cases(load("compatibility")))
    require(previous.keys() <= current.keys(), "released cases removed from suite")
    pressure(load("pressure"))
    require(load("gate")["ok"] is True, "deployment proof failed")
    for name, text in render(current, suite["summary"]).items():
        (args.directory / name).write_text(text)
        target = Path("bench") / name
        if args.update:
            target.write_text(text)
        require(target.exists() and target.read_text() == text, f"refresh {target} with --update")


if __name__ == "__main__":
    main()
