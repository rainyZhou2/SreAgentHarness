"""Score one fault window against a separately collected target audit."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys


OBJECTIVES = {
    "api": (30, ("same_work", "conflict_rejected")),
    "worker": (90, ("higher_fence", "late_commit_refused", "no_tool_replay")),
    "scheduler": (180, ("higher_epoch", "late_release_refused", "no_resend", "receipts_matched")),
    "zone": (300, ("old_primary_fenced", "synchronous_ack", "artifacts_read", "work_taken_over")),
    "jetstream": (600, ("quorum_restored", "both_streams_replicated", "pending_drained", "replay_after_dedup")),
    "region_read": (1800, ("checkpoint_complete", "keys_available", "read_only", "history_read")),
    "region_write": (3600, ("checkpoint_complete", "old_region_fenced", "receipts_matched",
                            "stale_grant_refused", "fresh_approval", "safe_failback")),
}


def nonnegative(v):
    return type(v) is int and 0 <= v <= 2**53 - 1


def identity(value):
    return isinstance(value, str) and 0 < len(value) <= 256 and value == value.strip()


def fields(value):
    return value if isinstance(value, dict) else {}


def records(value):
    return value if isinstance(value, list) else []


def assess(run, audit):
    failures, gaps = set(), set()
    fault = run.get("fault")
    limit, checks = OBJECTIVES[fault]
    start, confirmed = run.get("injected_ms"), run.get("confirmed_ms")
    error = run.get("clock_error_ms")
    if not nonnegative(start) or not nonnegative(confirmed) or confirmed < start:
        gaps.add("unconfirmed_injection")
    if not nonnegative(error):
        gaps.add("clock_not_calibrated")
        error = 0
    if (not identity(run.get("experiment")) or not identity(run.get("image"))
            or not re.fullmatch(r"sha256:[a-f0-9]{64}", run["image"])
            or audit.get("experiment") != run.get("experiment") or audit.get("image") != run.get("image")
            or not identity(audit.get("source")) or not identity(run.get("source"))
            or audit.get("source") == run.get("source")):
        gaps.add("unbound_audit")
    for name in checks:
        result = fields(run.get("checks")).get(name)
        if result is not True:
            (failures if result is False else gaps).add(name)
    committed, restored = run.get("committed"), run.get("restored")
    if not isinstance(committed, list) or not committed or not isinstance(restored, list):
        gaps.add("missing_transaction_log")
    elif not all(map(identity, committed + restored)):
        gaps.add("invalid_transaction_log")
    else:
        if len(set(committed)) != len(committed) or len(set(restored)) != len(restored):
            failures.add("duplicate_transaction")
        if set(committed) - set(restored):
            failures.add("lost_transaction")

    def threshold(delta, cap, name):
        if delta - error > cap:
            failures.add(name)
        elif delta + error > cap:
            gaps.add(name + "_uncertain")

    if fault.startswith("region"):
        point = run.get("checkpoint_ms")
        if not nonnegative(point) or not nonnegative(start) or point > start:
            gaps.add("missing_checkpoint")
        else:
            threshold(start - point, 300000, "rpo_exceeded")
    expected = fields(run.get("expect"))
    if not expected:
        gaps.add("empty_target_scope")
    seen = set()
    for effect in map(fields, records(audit.get("effects"))):
        key = effect.get("key")
        writes, calls = effect.get("writes"), effect.get("calls")
        if not identity(key) or not nonnegative(writes) or not nonnegative(calls):
            gaps.add("incomplete_receipt")
            continue
        if key in seen or writes > 1:
            failures.add("duplicate_effect")
        seen.add(key)
        if writes > calls:
            failures.add("inconsistent_target_audit")
        if effect.get("authorized") is not True:
            (failures if effect.get("authorized") is False and writes else gaps).add("authority")
        if key not in expected:
            (failures if writes else gaps).add("unplanned_effect")
            continue
        plan = fields(expected[key])
        if (not identity(plan.get("target_uid")) or not nonnegative(plan.get("writes"))
                or plan["writes"] > 1):
            gaps.add("invalid_effect_plan")
        elif plan["target_uid"] != effect.get("target_uid") or plan["writes"] != writes:
            failures.add("wrong_effect")
        if fault in {"scheduler", "region_write"} and calls > 1:
            failures.add("resend")
    if set(expected) - seen:
        gaps.add("missing_target_receipt")

    previous = first = stable = last = None
    for probe in map(fields, records(run.get("probes"))):
        at = probe.get("at_ms")
        if not nonnegative(at) or not nonnegative(start) or at < start or previous is not None and at <= previous:
            gaps.add("invalid_probe_order")
            first = None
            continue
        healthy = probe.get("healthy")
        if type(healthy) is not bool:
            gaps.add("unknown_probe")
        if at - (previous if previous is not None else start) > 15000:
            gaps.add("probe_gap")
            first = None
        previous = at
        if healthy is not True or not nonnegative(confirmed) or at < confirmed:
            first = None
            continue
        if first is None:
            first = at
        if stable is None and at - first >= 60000 + error:
            stable, last = first, at
    if stable is None:
        gaps.add("no_sustained_window")
    if (nonnegative(start) and previous is not None and "probe_gap" not in gaps
            and "unconfirmed_injection" not in gaps and "invalid_probe_order" not in gaps):
        threshold((stable if stable is not None else first if first is not None else previous) - start,
                  limit * 1000, "rto_exceeded")
    through = audit.get("complete_through_ms")
    if not nonnegative(through) or last is None or through < last + error:
        gaps.add("short_target_audit")
    return {
        "verdict": "FAIL" if failures else "INCONCLUSIVE" if gaps else "PASS",
        "fault": fault, "rto_target_seconds": limit,
        "first_recovered_ms": stable - start if stable is not None else None,
        "sustained_ms": last - start if last is not None else None,
        "failures": sorted(failures), "missing": sorted(gaps),
    }


def unique(pairs):
    data = dict(pairs)
    if len(pairs) != len(data):
        raise ValueError("duplicate field")
    return data


def load(path):
    with Path(path).open("rb") as stream:
        raw = stream.read((32 << 20) + 1)
    if len(raw) > 32 << 20:
        raise ValueError("oversized audit")
    return json.loads(raw, object_pairs_hook=unique), hashlib.sha256(raw).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run")
    parser.add_argument("target")
    args = parser.parse_args()
    try:
        run, source = load(args.run)
        target, audit = load(args.target)
        report = assess(run, target)
        report.update(run_sha256=source, audit_sha256=audit)
    except (AttributeError, KeyError, OSError, RecursionError, TypeError, ValueError):
        report = {"verdict": "INCONCLUSIVE", "missing": ["invalid_input"]}
    print(json.dumps(report, sort_keys=True))
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[report["verdict"]]


if __name__ == "__main__":
    sys.exit(main())
