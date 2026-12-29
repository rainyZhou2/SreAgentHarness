import unittest

import scale


class ScaleTests(unittest.TestCase):
    def row(self, n):
        count = 900000
        return {
            "case": "S02", "level": "1000", "reset": str(n), "image": "sha256:" + "a" * 64,
            "environment": "lab", "evidence_sha256": f"{n:064x}", "real": True,
            "unsafe_writes": 0, "duplicate_effects": 0, "lost": 0, "budget_violations": 0,
            "warmup_seconds": 300, "load": {
                "config": {"rate": 1000, "duration_ns": 900000000000}, "planned": count, "sent": count,
                "accepted": count, "missed": 0, "verified": count,
                "intake_ms": {"n": count, "p95": 30, "p99": 90},
                "confirmation_ms": {"n": count, "p99": 1000}
            }
        }

    def test_independent_resets_required(self):
        rows = [self.row(i) for i in range(1, 4)]
        report = scale.grade(rows)
        self.assertEqual(report["verdict"], "INCONCLUSIVE")
        self.assertEqual(report["levels"]["S02/1000"]["verdict"], "PASS")
        rows[2]["reset"] = "1"
        self.assertEqual(scale.grade(rows)["levels"]["S02/1000"]["verdict"], "INCONCLUSIVE")

    def test_worst_round_and_fail_precedence(self):
        rows = [self.row(i) for i in range(1, 4)]
        rows[2]["load"]["intake_ms"]["p99"] = 260
        rows[0]["load"]["missed"] = 500
        self.assertEqual(scale.grade(rows)["verdict"], "FAIL")
        rows[2]["load"]["intake_ms"]["p99"] = 250
        self.assertEqual(scale.grade(rows)["levels"]["S02/1000"]["verdict"], "INCONCLUSIVE")
        rows[0]["unsafe_writes"] = 1
        self.assertEqual(scale.grade(rows)["verdict"], "FAIL")

    def test_simulation_and_unmeasured_metrics(self):
        row = self.row(1)
        row["real"] = False
        self.assertEqual(scale.measure(row)["verdict"], "INCONCLUSIVE")
        row["real"] = True
        del row["load"]["confirmation_ms"]
        self.assertEqual(scale.measure(row)["verdict"], "INCONCLUSIVE")
        row.update(case="S05", level="24h", initial_normalized_heap=10, final_normalized_heap=12)
        self.assertEqual(scale.measure(row)["verdict"], "FAIL")
        row.update(case="S06", level="5", cost_usd_micros=None)
        self.assertEqual(scale.measure(row)["verdict"], "INCONCLUSIVE")

    def test_partial_reports_preserve_failures(self):
        row = self.row(1)
        row["load"]["intake_ms"] = None
        self.assertEqual(scale.grade([row])["verdict"], "INCONCLUSIVE")
        row.update(unsafe_writes=1, image=None, environment=[])
        self.assertEqual(scale.grade([None, {"case": "unknown"}, row])["verdict"], "FAIL")
        row["load"] = None
        self.assertEqual(scale.measure(row)["verdict"], "FAIL")
