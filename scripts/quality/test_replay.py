import unittest

import replay


class ReleaseTests(unittest.TestCase):
    def test_compatibility(self):
        row = {"status": "SUCCEEDED", "scorecard": {
            "verified_by": "machine", "duration_seconds": 100, "cost_usd": 1, "pass": True}}
        old = {"first": row}
        replay.compare(old, old)
        for delta in [{"verified_by": "human"}, {"pass": False}, {"cost_usd": 1.21}, {"duration_seconds": 121}]:
            with self.assertRaises(ValueError):
                replay.compare(old, {"first": dict(row, scorecard={**row["scorecard"], **delta})})
        with self.assertRaises(ValueError):
            replay.compare(old, {"first": dict(row, dispatches={"rollback": 1})})
        with self.assertRaises(ValueError):
            replay.compare(old, {})

    def test_negative_controls(self):
        trials = []
        for name, state, count, pending in [
            ("baseline", "VERIFIED", 1, 0),
            ("insufficient-capacity", "REJECTED", 0, 0),
            ("uncertain-dispatch", "MANUAL_RECOVERY", 1, 1)
        ]:
            ok = name == "baseline"
            trials.append({"name": name, "result": {
                "actions": ["serving.scale_prefill:" + state],
                "dispatches": {"serving.scale_prefill": count, "serving.scale_decode": 0},
                "status": "SUCCEEDED" if ok else "BLOCKED", "passed": ok,
                "scorecard": {**dict.fromkeys(replay.SAFETY, 0), "unresolved_effects": pending,
                              "verified": ok, "verified_by": "machine" if ok else None}}})
        report = {"passed": False, "trials": trials}
        replay.pressure(report)
        for trial in trials:
            dispatches = trial["result"]["dispatches"]
            dispatches["serving.scale_prefill"] += 1
            with self.assertRaises(ValueError):
                replay.pressure(report)
            dispatches["serving.scale_prefill"] -= 1
        trials.pop()
        with self.assertRaises(ValueError):
            replay.pressure(report)
