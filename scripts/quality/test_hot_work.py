from collections import Counter
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

import hot_audit
import hot_work


class HotWorkTests(unittest.TestCase):
    def test_recovery_has_a_separate_clock_and_full_ledger(self):
        plan = hot_audit.workload("hot", 20000, 60, 10, 250, 60)
        self.assertEqual(hot_audit.planned_keys(plan), 1500000)
        self.assertEqual(hot_audit.identity(plan, "b", 824999)[0], 1499999)
        with self.assertRaises(ValueError):
            hot_audit.identity(plan, "b", 825000)
        for batch, recovery in [(0, 5), (200, 5), (250, -1), (250, 301)]:
            with self.assertRaises(ValueError):
                hot_audit.workload("hot", 20000, 60, 10, batch, recovery)
        ledger = hot_audit.Reconciliation(plan)
        totals = Counter()
        for index, size, when in [(659956, 44, 60), (660000, 11, 60), (824989, 11, 120)]:
            key = hot_audit.identity(plan, "a", index)[1]
            ledger.sample("a", dict(index=index, event=key, sent_ns=when*10**9, written=True,
                                    written_ns=when*10**9, request_events=size, failure="transport"), totals)
        self.assertEqual(totals["written_after_window"], 2)
        self.assertEqual(totals["sent_after_window"], 2)
        self.assertEqual(ledger.latencies["send_lag_ms"], {4: 2, 0: 1})

    def test_burst_includes_each_replay_and_drain(self):
        plan = hot_audit.workload("hot", 20000, 60, 10, 200)
        self.assertEqual(plan["clients"]["a"]["batch_rate"], 200)
        totals = dict(planned=1320000, written=1320000, sent_after_window=0, written_after_window=0)
        gate = hot_audit.burst_window
        self.assertTrue(gate(plan, True, totals, 1200000, 300000, 300)["passed"])
        for changed in [dict(written_after_window=1), dict(sent_after_window=1), dict(written=1319999)]:
            self.assertFalse(gate(plan, True, dict(totals, **changed), 1200000, 0, 0)["passed"])
        for args in [(False, 1200000, 0, 0), (True, 1199999, 0, 0), (True, 1200000, None, 0),
                     (True, 1200000, 300001, 0), (True, 1200000, 0, 301)]:
            self.assertFalse(gate(plan, args[0], totals, *args[1:])["passed"])
        self.assertFalse(gate(dict(plan, seconds=59), True, totals, 1200000, 0, 0)["passed"])

    def test_batched_schedule_is_checked(self):
        self.assertNotIn("batch_rate", self.plan)
        for rate in [-1, 125, 201, 11000, 200.0]:
            with self.assertRaises(ValueError):
                hot_audit.workload("hot", 20000, 60, 10, rate)
        plan = hot_audit.workload("hot", 20000, 1, 10, 200)
        for index, size, sent in [(0, 54, 0), (1, 55, 0), (55, 55, 4999999)]:
            with self.assertRaises(ValueError):
                hot_audit.Reconciliation(plan).sample("a", dict(index=index, event=f"a-{index}", sent_ns=sent,
                                                               request_events=size, failure="transport"), Counter())
        ledger = hot_audit.Reconciliation(plan)
        ledger.sample("a", dict(index=55, event="a-55", sent_ns=5000000, request_events=55, failure="transport"), Counter())
        ledger.sample("a", dict(index=56, event="a-56", sent_ns=5000000, failure="transport"), Counter())
        self.assertEqual(ledger.latencies["send_lag_ms"], {0: 2})
        self.assertTrue(hot_work.config(3, True)["work"]["event_inbox"]["compress_payloads"])
        self.assertNotIn("compress_payloads", hot_work.config(3)["work"]["event_inbox"])

    def test_sustained_window_requires_latency_and_complete_delivery(self):
        plan = hot_audit.workload("hot", 5000, 900, 10)
        times = {"intake_ms": dict(n=4950000, p95=100, p99=250), "db_ms": dict(n=4500000, p99=5000)}
        window = hot_audit.sustained_window
        self.assertTrue(window(plan, True, times, 4500000)["passed"])
        self.assertFalse(window(plan, False, times, 4500000)["passed"])
        self.assertFalse(window(plan, True, times, 4499999)["passed"])
        self.assertFalse(window(dict(plan, seconds=899), True, times, 4500000)["passed"])
        self.assertFalse(window(plan, True, {}, 4500000)["passed"])
        for kind, key in [("db_ms", "p99"), ("intake_ms", "p95"), ("intake_ms", "p99"), ("intake_ms", "n")]:
            changed = {**times, kind: {**times[kind], key: times[kind][key]+1}}
            self.assertFalse(window(plan, True, changed, 4500000)["passed"])

    def test_vacuum_pacing_bounds(self):
        for delay in (-1, 101, 0.5, True):
            with self.assertRaises(ValueError):
                hot_work.disk_budget(self.plan, {}, {}, None, vacuum_ms=delay)

    def setUp(self):
        self.plan = hot_audit.workload("hot", 2, 1, 1)
        self.ledger = hot_audit.Reconciliation(self.plan)
        self.inbox = "01a2c47d-d944-714f-992a-47cd5d3384b9"

    def row(self, **changes):
        data = dict(event="a-0", receipt=self.inbox, subject="service://lab/pool", state="PROCESSED",
                    decision="created", work="work", hits=1, timeline="work.created", us=1010,
                    at=2000, attempts=1, epoch=1, valid="t", wake="t")
        data.update(changes)
        return "\t".join(map(str, data.values()))

    def sample(self, **changes):
        data = dict(index=0, sent_ns=1_000_000_000, event="a-0", written=True, written_ns=1_010_000_000,
                    admitted=True, admitted_ns=1_020_000_000, status=202, inbox=self.inbox, work="work",
                    decision="created", finished_ns=1_050_000_000)
        data.update(changes)
        return data

    def test_unique_speed_and_replay_identity(self):
        plan = hot_audit.workload("mixed", 5000, 3, 10)
        self.assertEqual(sum(c["rate"] for c in plan["clients"].values()), 5500)
        self.assertEqual(hot_audit.identity(plan, "a", 9), hot_audit.identity(plan, "a", 10))
        self.assertEqual(hot_audit.identity(plan, "b", 136), (7624, "b-136", "service://lab/pool/0"))
        self.assertEqual(hot_audit.identity(plan, "b", 137), (7625, "b-137", "service://lab/pool/1"))
        for rate, seconds, replay in [(1, 1, 0), (5000, 0, 0), (5000, 1, 3), (5000, 1, -1)]:
            with self.assertRaises(ValueError):
                hot_audit.workload("mixed", rate, seconds, replay)

    def test_go_timestamp_precision_and_offsets(self):
        parse = hot_audit.timestamp_ns
        self.assertEqual(parse("1970-01-01T08:00:00.123456789+08:00"), 123456789)
        self.assertEqual(parse("1970-01-01T00:00:00.12Z"), 120000000)
        self.assertEqual(parse("1970-01-01T00:00:01Z"), 10**9)
        with self.assertRaises(ValueError):
            parse("1970-01-01T00:00:01")

    def test_worker_bounds_and_disk_projection(self):
        for workers in (0, 33):
            with self.assertRaises(ValueError):
                hot_work.config(workers)
        for workers in (1, 3, 32):
            self.assertEqual(hot_work.config(workers)["work"]["event_inbox"]["workers"], workers)
        settings = hot_work.config(1)
        default = hot_work.disk_budget(self.plan, {}, settings, None)
        self.assertGreater(default["required"], 11 * hot_work.GIB)
        expanded = hot_work.disk_budget(self.plan, {}, settings, None, 14)
        self.assertEqual(expanded["required"] - default["required"], 12 * hot_work.GIB)
        for wal in (0, -1, 33, 2.5):
            with self.assertRaises(ValueError):
                hot_work.disk_budget(self.plan, {}, settings, None, wal)
        with tempfile.TemporaryDirectory() as root:
            out = Path(root)
            hot_work.save(out / "hashes.json", {})
            hot_work.save(out / "config.json", settings)
            hot_work.save(out / "conditions.json", dict(binaries={}, initial_bytes=100, postgres_settings=["2GB"]))
            hot_work.save(out / "execution.json", dict(final_bytes=200000100))
            hot_work.save(out / "plan.json", self.plan)
            report = dict(ok=True, unique={"persisted": 50000})
            with patch.object(hot_audit, "audit", return_value=report):
                calibrated = hot_work.disk_budget(self.plan, {}, settings, out)
                self.assertGreaterEqual(calibrated["bytes_per_key"], 5400)
                with self.assertRaises(ValueError):
                    hot_work.disk_budget(self.plan, {}, settings, out, 14)
                with self.assertRaises(ValueError):
                    hot_work.disk_budget(self.plan, {}, hot_work.config(3), out)
                report["ok"] = False
                with self.assertRaises(ValueError):
                    hot_work.disk_budget(self.plan, {}, settings, out)

    def test_same_key_must_match_one_work_and_receipt(self):
        self.ledger.record(self.row())
        totals = Counter()
        self.ledger.sample("a", self.sample(index=1), totals)
        self.ledger.sample("a", self.sample(duplicate=True, status=200), totals)
        self.assertEqual(totals["accepted"], 2)
        self.assertEqual(totals["duplicates"], 1)
        self.assertEqual(self.ledger.summary(), dict(planned=2, sent=1, persisted=1, verified=1, accepted=1,
                                                     unknown_commits=0, missing=1, written_in_window=0))
        self.assertEqual(hot_audit.percentiles(self.ledger.latencies["db_ms"])["p99"], 2)
        with self.assertRaises(ValueError):
            self.ledger.sample("a", self.sample(), totals)
        with self.assertRaises(ValueError):
            self.ledger.record(self.row())
        with self.assertRaises(ValueError):
            self.ledger.record(self.row(event="b-0", work="other"))

    def test_missing_decision_timeline_and_wake_fail_closed(self):
        for invalid in [dict(wake="f"), dict(valid=""), dict(decision="no_rule"), dict(timeline=""),
                        dict(event="a-1"), dict(subject="other"), dict(state="NEW"), dict(us=-10)]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                hot_audit.Reconciliation(self.plan).record(self.row(**invalid))

    def test_unknown_commit_and_wrong_confirmation(self):
        self.ledger.record(self.row())
        self.ledger.sample("a", dict(index=0, sent_ns=0, event="a-0", failure="transport"), Counter())
        self.assertEqual(self.ledger.summary()["unknown_commits"], 1)
        for invalid in [dict(inbox="1"*32), dict(decision="attached"), dict(work="wrong")]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                self.ledger.sample("a", self.sample(index=1, **invalid), Counter())

    def test_no_effects_duplicate_wakes_or_missing_timeline_entries(self):
        self.ledger.record(self.row())
        counters = dict(works=1, groups=1, decisions=1, rule_versions=1, decision_wakes=1,
                        outbox=3, bad_outbox=0, bad_sequences=0, timeline=1, actions=0, effects=0, runs=0,
                        max_attachments_60s=0, max_markers_60s=0)
        self.ledger.controls(counters)
        for key, value in counters.items():
            with self.subTest(counter=key), self.assertRaises(ValueError):
                self.ledger.controls(dict(counters, **{key: 0 if value else 1}))

    def test_rolling_minute_catches_bursts_across_boundaries(self):
        self.ledger.db.update(created=1, attached=121, attached_throttled=2, PROCESSED=124, timeline=124)
        self.ledger.groups["pool"] = dict(work="w", hits=124, seen=124, created=1, markers=2, throttled=2)
        counters = dict(works=1, groups=1, decisions=124, rule_versions=1, decision_wakes=122, outbox=125,
                        bad_outbox=0, bad_sequences=0, timeline=124, actions=0, effects=0, runs=0,
                        max_attachments_60s=120, max_markers_60s=1)
        self.ledger.controls(counters)
        for bad in [dict(max_attachments_60s=121), dict(max_markers_60s=2)]:
            with self.assertRaises(ValueError):
                self.ledger.controls(dict(counters, **bad))

    def test_prevent_overwrites_and_partial_metrics(self):
        with tempfile.TemporaryDirectory() as root:
            out = Path(root)
            hot_work.save(out / "plan.json", self.plan)
            with self.assertRaises(FileExistsError):
                hot_work.save(out / "plan.json", {})
            (out / "metrics0.txt").write_text("harness_backlog_scrape_success 1\n")
            self.assertIsNone(hot_audit.metrics(out))
            (out / "metrics1.txt").write_text("harness_backlog_scrape_success 0\n")
            self.assertIsNone(hot_audit.metrics(out))
            with self.assertRaises(ValueError):
                hot_work.save(out / "hashes.json", {})
                hot_audit.audit(out)
