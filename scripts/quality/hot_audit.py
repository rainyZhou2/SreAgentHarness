"""Independent source, HTTP, Work and database reconciliation for hot_work."""
from collections import Counter, defaultdict
from datetime import datetime
import gzip
import hashlib
import json
import re

CONTROLS = """
WITH rolling AS (
 SELECT type,count(*) OVER (PARTITION BY tenant_id,work_id,type ORDER BY occurred_at
           RANGE BETWEEN interval '1 minute' PRECEDING AND CURRENT ROW) AS n
 FROM work_events WHERE type IN ('work.event_attached','work.events_throttled')
)
SELECT json_build_object(
 'max_attachments_60s', (SELECT coalesce(max(n),0) FROM rolling WHERE type='work.event_attached'),
 'max_markers_60s', (SELECT coalesce(max(n),0) FROM rolling WHERE type='work.events_throttled'),
 'works', (SELECT count(*) FROM agent_works),
 'groups', (SELECT count(*) FROM work_correlations),
 'decisions', (SELECT count(*) FROM event_correlation_decisions),
 'rule_versions', (SELECT count(DISTINCT rule_version) FROM event_correlation_decisions),
 'decision_wakes', (SELECT count(DISTINCT detail#>>'{wakes,0,id}') FROM event_correlation_decisions WHERE detail?'wakes'),
 'outbox', (SELECT count(*) FROM work_outbox_messages),
 'bad_outbox', (SELECT count(*) FROM work_outbox_messages o LEFT JOIN agent_works w
   ON w.tenant_id=o.tenant_id AND w.id=o.work_id WHERE w.id IS NULL OR o.subject<>'harness.work.wake'
   OR o.payload->>'work_id' IS DISTINCT FROM o.work_id::text OR o.published_at IS NULL),
 'bad_sequences', (SELECT count(*) FROM agent_works w LEFT JOIN
   (SELECT tenant_id,work_id,count(*) AS n,min(event_seq) AS lo,max(event_seq) AS hi
    FROM work_events GROUP BY 1,2) e ON e.tenant_id=w.tenant_id AND e.work_id=w.id
    WHERE e.lo IS DISTINCT FROM 1 OR e.hi<>e.n OR e.hi<>w.last_event_seq),
 'timeline', (SELECT count(*) FROM work_events WHERE type IN ('work.created','work.event_attached','work.events_throttled')),
 'actions', (SELECT count(*) FROM work_actions),
 'effects', (SELECT count(*) FROM external_tool_effects),
 'runs', (SELECT count(*) FROM agent_runs))
"""

EVENTS = """
SELECT i.external_event_id,i.id,i.subject_ref,i.processing_state,i.decision,i.work_id,c.hits,e.type,
       (extract(epoch FROM i.updated_at-i.received_at)*1e6)::bigint,
       (extract(epoch FROM i.updated_at)*1e6)::bigint,
       i.attempts,i.lease_epoch,
       i.tenant_id='load' AND i.source='probe' AND i.event_type='signal.observed'
       AND i.lease_owner IS NULL AND i.lease_until IS NULL AND i.last_error IS NULL
       AND d.decision=i.decision AND d.work_id=i.work_id AND d.rule_name='hot-signal'
       AND d.rule_version=i.routing_version AND d.detail->>'rule_version'=d.rule_version
       AND d.detail->>'tenant_id'=i.tenant_id AND d.detail->>'inbox_id'=i.id::text
       AND d.detail->>'work_id'=i.work_id::text AND d.detail->>'decision'=i.decision
       AND d.detail->>'rule_name'=d.rule_name AND d.detail->>'basis'='deterministic'
       AND jsonb_array_length(d.detail->'candidates')=1 AND d.detail#>>'{candidates,0,work_id}'=i.work_id::text
       AND d.detail#>>'{candidates,0,chosen}'='true' AND d.detail#>>'{candidates,0,relation}'='same_group'
       AND c.rule=d.rule_name AND w.status='WAITING' AND w.template_id='review'
       AND w.goal->'subject_refs'=jsonb_build_array(i.subject_ref) AND (i.decision='created')=(w.source_event=i.id::text),
       CASE WHEN i.decision='attached_throttled' THEN NOT (d.detail?'wakes')
            ELSE jsonb_array_length(d.detail->'wakes')=1 AND d.detail#>>'{wakes,0,work_id}'=i.work_id::text
                 AND o.id IS NOT NULL END
FROM event_inbox i
LEFT JOIN event_correlation_decisions d ON d.tenant_id=i.tenant_id AND d.inbox_id=i.id
LEFT JOIN agent_works w ON w.tenant_id=i.tenant_id AND w.id=i.work_id
LEFT JOIN work_correlations c ON c.tenant_id=i.tenant_id AND c.group_key=d.detail->>'group_key' AND c.work_id=w.id
LEFT JOIN work_outbox_messages o ON o.tenant_id=i.tenant_id AND o.work_id=w.id AND o.id=(d.detail#>>'{wakes,0,id}')::uuid
LEFT JOIN work_events e ON e.tenant_id=i.tenant_id AND e.work_id=i.work_id AND e.causation_id=i.id::text
    AND e.type IN ('work.created','work.event_attached','work.events_throttled')
"""


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024*1024), b""):
            h.update(chunk)
    return h.hexdigest()


def workload(scenario, rate, seconds, every, batch_rate=0, recovery_seconds=0):
    if (scenario not in ("hot", "mixed") or not 2 <= rate <= 20000 or rate % 2 or not 1 <= seconds <= 3600
            or not 0 <= every <= rate//2 or every and (rate//2) % every):
        raise ValueError("require 2..20000 unique/s, an even split with whole redeliveries, and 1..3600 seconds")
    per_client = rate//2 + (rate//2//every if every else 0)
    if type(batch_rate) is not int or batch_rate and (batch_rate < 200 or per_client % batch_rate
                                                     or not 2 <= per_client//batch_rate <= 64):
        raise ValueError("require at least 200 batches/s per client with 2..64 deliveries in each whole batch")
    arrival = dict(batch_rate=batch_rate) if batch_rate else {}
    recovery = {}
    if type(recovery_seconds) is not int or not 0 <= recovery_seconds <= 300:
        raise ValueError("recovery requires 0..300 seconds")
    if recovery_seconds:
        if (rate, seconds) != (20000, 60) or not batch_rate or every and 2500 % every:
            raise ValueError("recovery requires a 60s 20k/s batch source with whole replays at 5k/s")
        lower = 2500 + (2500//every if every else 0)
        if lower % batch_rate or lower < 2*batch_rate:
            raise ValueError("recovery requires whole batches at 5k/s")
        recovery = dict(recovery_rate=5000, recovery_seconds=recovery_seconds)
    clients = {}
    for name in ("a", "b"):
        clients[name] = dict(tenant="load", source="probe", type="signal.observed", subject="service://lab/pool",
                             rate=per_client, redeliver_every=every, batch_size=64, event_bytes=1024,
                             subject_span=125 if name == "b" and scenario == "mixed" else 0,
                             concurrency=64, verify_concurrency=32, **arrival)
        if recovery:
            clients[name].update(recovery_rate=lower, recovery_seconds=recovery_seconds)
    return dict(scenario=scenario, rate=rate, seconds=seconds, redeliver_every=every, clients=clients, **arrival, **recovery)


def planned_keys(plan):
    return plan["rate"] * plan["seconds"] + plan.get("recovery_rate", 0) * plan.get("recovery_seconds", 0)


def deliveries(cfg, seconds):
    return cfg["rate"] * seconds + cfg.get("recovery_rate", 0) * cfg.get("recovery_seconds", 0)


def phase(cfg, seconds, index):
    boundary = seconds * cfg["rate"]
    if index < boundary:
        return index, cfg["rate"], 0, seconds
    return index - boundary, cfg["recovery_rate"], seconds, seconds + cfg["recovery_seconds"]


def source_key(name, cfg, ordinal):
    n, span = cfg["redeliver_every"], cfg["subject_span"]
    index = ordinal + (ordinal//n if n else 0)
    subject = cfg["subject"] + (f"/{ordinal//span}" if span else "")
    return f"{name}-{index}", subject


def source_digest(plan):
    h = hashlib.sha256()
    for name, cfg in plan["clients"].items():
        for ordinal in range(planned_keys(plan)//2):
            event, subject = source_key(name, cfg, ordinal)
            h.update(f"{event}\t{subject}\n".encode())
    return h.hexdigest()


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def timestamp_ns(value):
    # Python 3.9 only accepts 3 or 6 fractional digits, Go emits 0 to 9.
    match = re.fullmatch(r"(.*T\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)", value)
    check(match, "invalid timestamp")
    base, fraction, zone = match.groups()
    whole = datetime.fromisoformat(base + zone.replace("Z", "+00:00"))
    return int(whole.timestamp()) * 10**9 + int((fraction or "").ljust(9, "0"))


def percentiles(hist):
    total = sum(hist.values())
    result = {"n": total}
    n = 0
    for value, count in sorted(hist.items()):
        n += count
        for p in (50, 95, 99, 100):
            if n*100 >= total*p:
                result.setdefault("p" + str(p), value)
    return result


DECISIONS = ("", "created", "attached", "attached_throttled")
ORIGINAL, REPLAY, ACK, NEW, VERIFIED, ON_TIME = (1, 2, 4, 8, 16, 32)


def identity(plan, name, index):
    cfg = plan["clients"][name]
    check(0 <= index < deliveries(cfg, plan["seconds"]), "index out of bounds")
    n = cfg["redeliver_every"]
    ordinal = index - ((index+1)//(n+1) if n else 0)
    event, subject = source_key(name, cfg, ordinal)
    slot = ordinal + (planned_keys(plan)//2 if name == "b" else 0)
    return slot, event, subject


class Reconciliation:
    def __init__(self, plan):
        self.plan = plan
        self.unique = planned_keys(plan)
        self.receipts = bytearray(16 * self.unique)
        self.flags = bytearray(self.unique)
        self.decisions = bytearray(self.unique)
        self.groups = {}
        self.db = Counter()
        self.latencies = defaultdict(Counter)
        self.windows = {}

    def observe(self, second, key, ns):
        check(ns >= 0, "negative latency")
        ms = (ns + 999999)//1000000
        self.latencies[key][ms] += 1
        window = second//10 * 10
        if window not in self.windows:
            self.windows[window] = defaultdict(Counter)
        self.windows[window][key][ms] += 1

    def record(self, line):
        (event, inbox, subject, state, decision, work, hits, timeline, us, at, attempts,
         epoch, valid, wake) = line.rstrip("\n").split("\t")
        name, index = event.split("-")
        slot, expected, ref = identity(self.plan, name, int(index))
        check((event, subject) == (expected, ref), "wrong database key or subject " + event)
        pos = slot * 16
        receipt = bytes.fromhex(inbox.replace("-", ""))
        check(len(receipt) == 16 and any(receipt) and not any(self.receipts[pos:pos+16]), "duplicate key " + event)
        self.receipts[pos:pos+16] = receipt
        self.db[state] += 1
        if state in ("NEW", "FAILED", "DEAD"):
            check(not decision and not work and not timeline, "unfinished event has side effects " + event)
            return
        check(state == "PROCESSED" and valid == wake == "t" and decision in DECISIONS[1:] and work,
              "invalid decision, Work, or outbox " + event)
        expected_type = {"created": ("work.created",), "attached": ("work.event_attached",),
                         "attached_throttled": ("", "work.events_throttled")}
        check(timeline in expected_type[decision], "invalid timeline " + event)
        self.decisions[slot] = DECISIONS.index(decision)
        self.db[decision] += 1
        self.db["timeline"] += bool(timeline)
        check(int(attempts) >= 1 and int(epoch) >= int(attempts), "invalid attempts or lease " + event)
        self.db["retried"] += (int(attempts) != 1 or int(epoch) != 1)
        group = self.groups.setdefault(ref, dict(work=work, hits=int(hits), seen=0, created=0, markers=0,
                                                 throttled=0, last=int(at)))
        check((work, int(hits)) == (group["work"], group["hits"]), "split Work " + event)
        group["created"] += decision == "created"
        group["markers"] += timeline == "work.events_throttled"
        group["throttled"] += decision == "attached_throttled"
        group["seen"] += 1
        group["last"] = max(group["last"], int(at))
        offset, rate, start, _ = phase(self.plan["clients"][name], self.plan["seconds"], int(index))
        self.observe(start + offset//rate, "db_ms", int(us)*1000)

    def controls(self, counters):
        for key in ("actions", "effects", "runs", "bad_outbox", "bad_sequences"):
            check(counters[key] == 0, "unexpected " + key)
        check(len(self.groups) == len({g["work"] for g in self.groups.values()})
              == counters["groups"] == counters["works"] == self.db["created"], "incorrect Work count")
        check(counters["decisions"] == self.db["PROCESSED"] and counters["rule_versions"] == int(bool(self.groups))
              and counters["timeline"] == self.db["timeline"], "database counts disagree")
        check(counters["outbox"] >= counters["decision_wakes"] == self.db["created"] + self.db["attached"],
              "missing or reused wake")
        check(bool(self.db["attached"]) == bool(counters["max_attachments_60s"]) and
              counters["max_attachments_60s"] <= 120, "rolling attachment limit violated")
        check(counters["max_markers_60s"] == int(bool(self.db["attached_throttled"])),
              "missing or repeated throttle marker in a rolling minute")
        for ref, group in self.groups.items():
            check(group["seen"] == group["hits"] and group["created"] == 1, "hit count or creation mismatch " + ref)
            check(bool(group["markers"]) == bool(group["throttled"]), "incorrect throttle marker " + ref)
            attached = group["hits"] - group["throttled"] - 1
            check(min(120, group["hits"]-1) <= attached, "premature throttling " + ref)

    def sample(self, name, sample, totals):
        index = sample["index"]
        cfg = self.plan["clients"][name]
        slot, event, ref = identity(self.plan, name, index)
        bit = ORIGINAL if event == f"{name}-{index}" else REPLAY
        check(sample["event"] == event and not self.flags[slot] & bit, "duplicate or invalid sample " + event)
        flags = self.flags[slot] | bit
        offset, rate, start, end = phase(cfg, self.plan["seconds"], index)
        second = start + offset//rate
        duration = end * 10**9
        first = offset
        if cfg.get("batch_rate"):
            width = rate//cfg["batch_rate"]
            first -= offset % width
            check(sample.get("request_events") == (width if first == offset else None), "unexpected batch boundary")
        scheduled, sent = start * 10**9 + first * 10**9//rate, sample["sent_ns"]
        totals["sent"] += 1
        totals["sent_after_window"] += sent >= duration
        totals["requests"] += "request_events" in sample
        totals["request_events"] += sample.get("request_events", 0)
        self.observe(second, "send_lag_ms", sent - scheduled)
        if "written" in sample:
            self.observe(second, "write_lag_ms", sample["written_ns"] - scheduled)
            totals["written"] += 1
            totals["written_after_window"] += sample["written_ns"] >= duration
            if sample["written_ns"] < duration:
                flags |= ON_TIME
        if "admitted" in sample:
            receipt = bytes.fromhex(sample["inbox"].replace("-", ""))
            duplicate = sample.get("duplicate", False)
            check(any(receipt) and receipt == self.receipts[slot*16:slot*16+16]
                  and sample["status"] == (200 if duplicate else 202), "wrong receipt " + event)
            if not duplicate:
                check(not flags & NEW, "multiple new receipts " + event)
                flags |= NEW
            flags |= ACK
            totals["accepted"] += 1
            totals["duplicates"] += duplicate
            self.observe(second, "intake_ms", sample["admitted_ns"] - sent)
            self.observe(second, "planned_to_intake_ms", sample["admitted_ns"] - scheduled)
        if "failure" not in sample:
            check("admitted" in sample and self.decisions[slot] and self.groups[ref]["work"] == sample["work"]
                  and DECISIONS[self.decisions[slot]] == sample["decision"], "confirmation mismatch " + event)
            totals["verified"] += 1
            flags |= VERIFIED
            self.observe(second, "confirmation_ms", sample["finished_ns"] - sent)
            self.observe(second, "planned_to_confirmation_ms", sample["finished_ns"] - scheduled)
        self.flags[slot] = flags

    def client(self, out, name, code):
        report = read(out / (name + ".json"))
        config = report["config"]
        expected = dict(self.plan["clients"][name], run=name, expect_work=True, repeat=1,
                        duration_ns=self.plan["seconds"]*10**9, timeout_ns=12*10**9, queue_delay_ns=3*10**9)
        expected["async"] = True
        expected.setdefault("batch_rate", 0)
        expected.setdefault("recovery_rate", 0)
        expected.setdefault("recovery_seconds", 0)
        check(all(config.get(k, 0) == v for k, v in expected.items()), "changed generator settings")
        totals = Counter(planned=deliveries(config, self.plan["seconds"]))
        failures = Counter()
        with gzip.open(out / (name + ".jsonl.gz"), "rt") as stream:
            for raw in stream:
                sample = json.loads(raw)
                self.sample(name, sample, totals)
                if "failure" in sample:
                    failures[sample["failure"]] += 1
        totals["missed"] = totals["planned"] - totals["sent"]
        check(totals.pop("request_events", 0) == totals["sent"], "request size mismatch")
        for key in ["planned", "sent", "requests", "missed", "accepted", "written", "written_after_window",
                    "sent_after_window", "duplicates", "verified"]:
            check(totals[key] == report.get(key, 0), "incorrect generator count " + key)
        check(failures == report["failures"] and (code == 0) == (totals["verified"] == totals["planned"]),
              "inconsistent client result")
        return totals, failures, timestamp_ns(report["started"])

    def summary(self):
        counts = Counter(self.flags)
        for offset, flags in enumerate(self.flags):
            if not flags & (ORIGINAL | REPLAY):
                check(not any(self.receipts[16*offset:16*offset+16]), "unsubmitted key persisted")
        summary = {key: sum(n for f, n in counts.items() if f & mask) for key, mask in
                   (("sent", ORIGINAL | REPLAY), ("written_in_window", ON_TIME), ("accepted", ACK), ("verified", VERIFIED))}
        if self.plan.get("recovery_seconds"):
            span = self.plan["rate"] * self.plan["seconds"]//2
            summary["burst_written_in_window"] = sum(bool(f & ON_TIME) for base in (0, self.unique//2)
                                                     for f in self.flags[base:base+span])
        persisted = sum(self.db[k] for k in ("PROCESSED", "NEW", "FAILED", "DEAD"))
        return dict(summary, planned=self.unique, persisted=persisted, missing=self.unique-persisted,
                    unknown_commits=persisted-summary["accepted"])


def metrics(out):
    totals = Counter()
    for index in (0, 1):
        path = out / f"metrics{index}.txt"
        if not path.exists():
            return None
        lines = path.read_text().splitlines()
        if "harness_backlog_scrape_success 1" not in lines:
            return None
        for line in lines:
            if line.startswith(('harness_event_ingested_total{decision="', 'harness_event_correlation_batch_size_count{route="work"}',
                                'harness_event_correlation_batch_size_sum{route="work"}')):
                label, value = line.split()
                key = label.split('"')[1] if "decision=" in label else label.split("{")[0]
                totals[key] += int(float(value))
    return totals


def sustained_window(plan, reconciled, times, written):
    intake, db = times.get("intake_ms", {}), times.get("db_ms", {})
    planned = plan["seconds"] * plan["rate"]
    deliveries = plan["seconds"] * sum(c["rate"] for c in plan["clients"].values())
    checks = dict(
        workload=plan["rate"] in (1000, 2500, 5000) and plan["seconds"] >= 900,
        reconciled=reconciled, written_in_window=written == planned,
        measured=intake.get("n") == deliveries and db.get("n") == planned,
        intake_p95=intake.get("p95", 101) <= 100, intake_p99=intake.get("p99", 251) <= 250,
        correlation_p99=db.get("p99", 5001) <= 5000)
    return dict(passed=all(checks.values()), checks=checks)


def burst_window(plan, reconciled, totals, written, last_ms, drained_s):
    checks = dict(
        workload=plan["rate"] == 20000 and plan["seconds"] == 60,
        reconciled=reconciled, unique_in_window=written == planned_keys(plan),
        deliveries_in_window=totals["written"] == totals["planned"] and
        totals["sent_after_window"] == totals["written_after_window"] == 0,
        decisions=last_ms is not None and last_ms <= 300000, drained=drained_s <= 300)
    return dict(passed=all(checks.values()), checks=checks)


def audit(out):
    hashes = read(out / "hashes.json")
    expected = {"plan.json", "controls.json", "controls.sql", "config.json", "execution.json", "conditions.json",
                "drain.json", "events.tsv.gz", "export.sql",
                "a.json", "b.json", "a.jsonl.gz", "b.jsonl.gz"}
    check(expected.issubset(hashes), "incomplete evidence")
    for name, checksum in hashes.items():
        check(name == (out / name).name and digest(out / name) == checksum, "changed evidence " + name)
    plan = read(out / "plan.json")
    frozen = workload(plan["scenario"], plan["rate"], plan["seconds"], plan["redeliver_every"],
                      plan.get("batch_rate", 0), plan.get("recovery_seconds", 0))
    check(plan == dict(frozen, source_sha256=source_digest(frozen)), "source manifest mismatch")
    ledger = Reconciliation(plan)
    with gzip.open(out / "events.tsv.gz", "rt") as stream:
        for line in stream:
            ledger.record(line)
    controls = read(out / "controls.json")
    ledger.controls(controls)
    totals, failures = Counter(), Counter()
    exits = read(out / "execution.json")["exit_codes"]
    starts = []
    for idx, name in enumerate(("a", "b")):
        client, errors, started = ledger.client(out, name, exits[idx])
        starts.append(started)
        totals.update(client)
        failures.update(errors)
    unique = ledger.summary()
    observed = metrics(out)
    consistent = observed is not None and observed["accepted"] == totals["accepted"]-totals["duplicates"]
    if consistent:
        consistent = observed["duplicate"] == totals["duplicates"] and all(observed[k] == ledger.db[k] for k in DECISIONS[1:])
    drain = read(out / "drain.json")[-1]
    drained = drain["drained"]
    latencies = {k: percentiles(h) for k, h in ledger.latencies.items()}
    latest = max((g["last"] for g in ledger.groups.values()), default=None)
    after_window = None if latest is None else round((latest*1000 - max(starts) - plan["seconds"]*10**9)/10**6, 3)
    ok = (drained and consistent and totals["planned"] == totals["verified"]
          and unique["planned"] == unique["verified"] == ledger.db["PROCESSED"]
          and totals["accepted"] - totals["duplicates"] == unique["planned"])
    window = sustained_window(plan, ok, latencies, unique["written_in_window"])
    burst = burst_window(plan, ok, totals, unique["written_in_window"], after_window, drain["after_window"])
    return dict(ok=ok, sustained_window=window, burst_window=burst, drained=drained, metrics_match=consistent, metrics=observed, counts=totals,
                start_skew_ms=round((max(starts)-min(starts))/10**6, 3), last_decision_after_window_ms=after_window,
                unique_written_per_second=round(unique.get("burst_written_in_window", unique["written_in_window"])/plan["seconds"], 3),
                unique=unique, failures=failures, database=ledger.db, controls=controls, latencies=latencies,
                windows=[dict(start_s=s, **{k: percentiles(h) for k, h in hists.items()})
                         for s, hists in sorted(ledger.windows.items())])
