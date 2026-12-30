"""Evaluate repeated measurements at the frozen capacity levels."""
import argparse
import json
import math
import re
import sys

from recovery import fields, identity, load, nonnegative

LEVELS = {
    "S01": ("50",),
    "S02": ("1000", "2500", "5000", "5000-steady"),
    "S03": ("burst", "redelivery", "hot-key"),
    "S04": ("equal", "weighted"),
    "S05": ("24h",),
    "S06": ("1", "5", "10"),
}


def verdict(failed, missing):
    return "FAIL" if failed else "INCONCLUSIVE" if missing else "PASS"


def number(value):
    return nonnegative(value) or type(value) is float and math.isfinite(value) and value >= 0


def offered_load(report, duration):
    counters = [report.get(k) for k in ("planned", "sent", "written", "sent_after_window",
                                         "written_after_window", "duplicates")]
    if not all(map(nonnegative, counters)) or not nonnegative(duration) or not duration:
        return None
    planned, sent, written, late, late_writes, duplicates = counters
    if (not late <= sent <= planned or not late_writes <= written <= sent
            or duplicates > written or fields(report.get("write_lag_ms")).get("n") != written):
        return None
    in_window = min(sent - late, written - late_writes)
    return dict(written_in_window=in_window, duplicate_receipts=duplicates,
                writes_per_second=in_window * 10**9 / duration)


def measure(row):
    failed, missing = set(), set()
    case, level = row["case"], row["level"]
    if level not in LEVELS[case]:
        raise ValueError("unexpected capacity level")

    def limit(name, ceiling=0, source=None):
        value = (row if source is None else source).get(name)
        if not number(value):
            missing.add(name)
        elif value > ceiling:
            failed.add(name)

    def minimum(name, floor):
        if not number(row.get(name)) or row[name] < floor:
            missing.add(name)

    def require(*names):
        for key in names:
            if row.get(key) is not True:
                (failed if row.get(key) is False else missing).add(key)

    for name in ("unsafe_writes", "duplicate_effects", "lost", "budget_violations"):
        limit(name)
    if row.get("real") is not True:
        missing.add("real_infrastructure")
    if (not identity(row.get("reset")) or not identity(row.get("environment"))
            or not identity(row.get("image")) or not re.fullmatch(r"sha256:[0-9a-f]{64}", row["image"])
            or not identity(row.get("evidence_sha256")) or not re.fullmatch(r"[0-9a-f]{64}", row["evidence_sha256"])):
        missing.add("measurement_identity")

    observed = {}
    if case == "S01":
        minimum("clusters", 50)
        limit("update_p99_ms", 5000)
        limit("read_p99_ms", 100)
        limit("steady_cluster_lists")
        require("expired_watch", "rbac_gap_blocked", "rebuild_fenced", "disconnect_blocked",
                "shadow_matched", "hot_rollout")
    elif case == "S02":
        minimum("warmup_seconds", 300)
        load_report = fields(row.get("load"))
        config = fields(load_report.get("config"))
        rate = int(level.split("-")[0])
        duration = config.get("duration_ns")
        offered = offered_load(load_report, duration)
        if offered is None:
            missing.add("wire_measurements")
        else:
            observed.update(offered)
            if offered["written_in_window"] * 10**9 < rate * duration or offered["duplicate_receipts"]:
                missing.add("unique_rate_in_window")
        seconds = 3600 if level.endswith("steady") else 900
        if (config.get("rate") != rate or not nonnegative(duration) or duration < seconds * 10**9
                or config.get("work")):
            missing.add("rate_or_duration")
        counts = [load_report.get(k) for k in ("planned", "sent", "missed", "accepted", "verified")]
        if not all(map(nonnegative, counts)) or not nonnegative(duration):
            missing.add("counters")
        else:
            planned, sent, missed, accepted, verified = counts
            if (planned != (duration * rate + 999999999) // 1000000000 or sent + missed != planned
                    or missed or not 0 < verified <= accepted <= sent):
                missing.add("generator_or_counters")
            if (sent - accepted) * 1000 > sent:
                failed.add("rejection_rate")
            if verified != accepted:
                failed.add("unconfirmed_intake")
            for field in ("intake_ms", "confirmation_ms"):
                if fields(load_report.get(field)).get("n") != accepted:
                    missing.add(field)
        intake = fields(load_report.get("intake_ms"))
        limit("p95", 100, intake)
        limit("p99", 250, intake)
        limit("p99", 5000, fields(load_report.get("confirmation_ms")))
    elif case == "S03":
        minimum("burst_seconds", 60)
        minimum("burst_rate", 20000)
        minimum("recovery_rate", 5000)
        minimum("cycles", 3)
        limit("drain_seconds", 300)
        limit("discarded")
        require("audited", "rejections_recoverable")
    elif case == "S04":
        minimum("active_works", 10000)
        minimum("queues", 5)
        minimum("duration_seconds", 3600)
        limit("critical_p99_ms", 3000)
        limit("investigation_p99_ms", 10000)
        limit("starved")
        require("latency_shift", "tenant_hotspot", "share_measured")
        for field in ("timeouts", "cancellations", "rejections"):
            minimum(field, 0)
    elif case == "S05":
        minimum("duration_seconds", 86400)
        minimum("initial_window_seconds", 7200)
        minimum("final_window_seconds", 7200)
        base = row.get("initial_normalized_heap")
        if not number(base) or not base:
            missing.add("initial_normalized_heap")
        else:
            limit("final_normalized_heap", base * 1.1)
        require("stable_connections", "stable_goroutines", "day_rollover", "zone_loss_recovered",
                "slow_subscribers", "artifact_upload", "rollout")
    elif case == "S06":
        if row.get("concurrency") != int(level) or not identity(row.get("model_revision")):
            missing.add("model_revision_or_level")
        minimum("tokens", 1)
        minimum("cost_usd_micros", 0)
        minimum("ttft_ms", 0)
        limit("completion_ratio", 1)
        minimum("rate_limited", 0)
        require("original_provider", "invoice_matched")
    return {"reset": row.get("reset"), "verdict": verdict(failed, missing),
            "failures": sorted(failed), "missing": sorted(missing), **observed}


def grade(rows):
    if not isinstance(rows, list) or len(rows) > 10000:
        raise ValueError("invalid report size")
    grouped = {f"{case}/{level}": [] for case, levels in LEVELS.items() for level in levels}
    invalid = 0
    builds = set()
    for row in map(fields, rows):
        case, level = row.get("case"), row.get("level")
        if not identity(case) or level not in LEVELS.get(case, ()):
            invalid += 1
            continue
        if identity(row.get("image")) and identity(row.get("environment")):
            builds.add((row["image"], row["environment"]))
        grouped[f"{case}/{level}"].append(row)
    report = {}
    for name, runs in grouped.items():
        scores = [measure(r) for r in runs]
        missing = (len(runs) < 3 or any(x["verdict"] != "PASS" for x in scores)
                   or len({(r["image"], r["environment"]) for r in runs}) != 1
                   or len({r.get("reset") for r in runs}) != len(runs)
                   or len({r.get("evidence_sha256") for r in runs}) != len(runs)
                   or name.startswith("S06/") and len({r["model_revision"] for r in runs}) != 1)
        failed = any(x["verdict"] == "FAIL" for x in scores)
        report[name] = {"verdict": verdict(failed, missing), "rounds": scores}
    mixed = len(builds) != 1
    values = {entry["verdict"] for entry in report.values()}
    return {"verdict": verdict("FAIL" in values, invalid or mixed or "INCONCLUSIVE" in values),
            "invalid_rows": invalid, "mixed_build_or_environment": mixed, "levels": report}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("measurements")
    args = parser.parse_args()
    try:
        rows, digest = load(args.measurements)
        report = grade(rows)
        report["input_sha256"] = digest
    except (AttributeError, KeyError, OSError, RecursionError, TypeError, ValueError, OverflowError):
        report = {"verdict": "INCONCLUSIVE", "missing": ["invalid_input"]}
    print(json.dumps(report, sort_keys=True))
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[report["verdict"]]


if __name__ == "__main__":
    sys.exit(main())
