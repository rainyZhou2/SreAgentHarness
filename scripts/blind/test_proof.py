import unittest


class EvidenceTest(unittest.TestCase):
    def test_acks_cannot_be_replaced_by_deliveries(self):
        from proof import progressed
        before = {"HARNESS_WORKS": {"seq": 3, "ack": 3}, "HARNESS_RUNS": {"seq": 7, "ack": 7}}
        after = {"HARNESS_WORKS": {"seq": 10, "ack": 10}, "HARNESS_RUNS": {"seq": 11, "ack": 7}}
        self.assertFalse(progressed(before, after))
        after["HARNESS_RUNS"]["ack"] = 11
        self.assertTrue(progressed(before, after))
        after["HARNESS_WORKS"]["seq"] = 3
        self.assertFalse(progressed(before, after))

    def test_worker_identity_must_match_both_pods_and_exact_run_set(self):
        from proof import check_runs
        pods = {"worker-a", "worker-b"}
        expected = {"incident": "one", "repair": "two"}
        rows = [dict(work="incident", run="one", worker="worker-a-1"),
                dict(work="repair", run="two", worker="worker-b-1")]
        check_runs(rows, expected, pods)
        for change in ({"worker": "worker-a-2"}, {"worker": "other-1"}, {"run": "one"}, {"work": "other"}):
            with self.assertRaises(RuntimeError):
                check_runs([rows[0], dict(rows[1], **change)], expected, pods)
        with self.assertRaises(RuntimeError):
            check_runs(rows[:1], expected, pods)

    def test_reproduction_needs_distinct_units_and_reversed_order(self):
        from proof import check_trials
        pairs = [dict(Context="test", Trial=dict(ControlFirst=bool(i),
                Candidate=dict(Unit="p" + str(i), Samples=20, Failures=20),
                Control=dict(Unit="r" + str(i), Samples=20, Failures=0))) for i in range(2)]
        check_trials(pairs)
        for change in ({"Unit": "p0"}, {"Failures": 0}, {"Samples": 0}):
            with self.assertRaises(RuntimeError):
                check_trials([pairs[0], dict(pairs[1], Trial=dict(pairs[1]["Trial"],
                              Candidate=dict(pairs[1]["Trial"]["Candidate"], **change)))])
        pairs[1]["Trial"]["ControlFirst"] = False
        with self.assertRaises(RuntimeError):
            check_trials(pairs)

    def test_replay_requires_bound_fact_route_counts_and_identity(self):
        from proof import check_replay
        action = dict(id="a", intent_hash="hash", target_uid="id", target_ref="cfg",
                      args={"key": "pricing"}, inspect={"observed_version": "v2"})
        primary = dict(Requests=20, PrimaryOK=20, Failures=0)
        fallback = dict(Requests=20, FallbackOK=20, Failures=0)
        sample = dict(action_id="a", intent_hash="hash", target_uid="id", target="cfg", version="v2",
                      diff={"field": "data.pricing"}, baseline=primary, replay=fallback)
        sample["return"] = primary
        evidence = dict(verdict="passed", fact_id="f", sample=sample)
        outcome = {"evidence_refs": ["fact:f"]}
        check_replay(evidence, action, outcome)
        for field, value in (("target_uid", "other"), ("version", "old"), ("intent_hash", "drift"),
                             ("action_id", "b"), ("replay", dict(fallback, FallbackOK=19)),
                             ("return", dict(primary, Failures=1)), ("diff", {"field": "data.inventory"})):
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                check_replay(dict(evidence, sample=dict(sample, **{field: value})), action, outcome)
        with self.assertRaises(RuntimeError):
            check_replay(evidence, action, {"evidence_refs": ["fact:other"]})

    def test_closed_rejects_conflicting_terminal_events(self):
        from distributed import Client
        from unittest.mock import Mock
        client = Client("http://127.0.0.1:1", "test")
        client.get = Mock(side_effect=[{"status": "SUCCEEDED"}, {"items": [
            dict(type="work.lifecycle.closed", payload={"phase": phase}) for phase in ("accepted", "blocked")]}])
        with self.assertRaisesRegex(RuntimeError, "conflicting closure"):
            client.closed("w", "accepted")

    def test_no_post_with_credentials_outside_loopback(self):
        from distributed import call
        from unittest.mock import patch
        with patch("distributed.http.client.HTTPConnection") as conn:
            for base in ("http://remote:8443", "http://127.0.0.1@remote:80", "https://127.0.0.1:1234"):
                with self.assertRaises(RuntimeError):
                    call(base, "/api/works", "test", body={})
            conn.assert_not_called()

    def test_readiness_waits_for_a_matching_kubernetes_observation(self):
        from distributed import Client
        from unittest.mock import patch
        client = Client("http://127.0.0.1:1", "test")
        config = dict(version="32", uid="current")
        facts = {"items": [dict(source="kubernetes", value="32")]}
        with patch("distributed.call", side_effect=[
                {"items": None}, {"items": []}, {"items": [dict(source="kubernetes", value="31")]},
                facts, {"attributes": {"uid": "other"}}, facts, {"attributes": {"uid": "current"}}]):
            self.assertEqual([client.collected("west-", config) for _ in range(5)], [False] * 4 + [True])

    def test_proposals_and_reviews_are_distinct_bound_inferences(self):
        from bridge import PROPOSER, REVIEWER
        from proof import check_models
        reports = {"east-": dict(key="pricing", fault_kind="bad_response", relief={"action": {"id": "first"}},
                                 repair={"action": {"id": "second"}})}
        votes = [
            dict(kind="tool", lane="east-", phase="relief", model=PROPOSER, request="t1", query="east_checkout"),
            dict(kind="tool", lane="east-", phase="repair", model=PROPOSER, request="t2", query="east_checkout"),
            dict(kind="relief", lane="east-", model=PROPOSER, request="a",
                 proposed=dict(key="pricing", before="primary", after="reserve", cause="Order total 0 does not match 19")),
            dict(kind="repair", lane="east-", model=PROPOSER, request="b",
                 proposed=dict(key="pricing", before="reserve", after="adaptive", cause="healthy")),
            dict(kind="review", target="east-observer-pricing", action="first", model=REVIEWER,
                 request="c", choice="approve"),
            dict(kind="review", target="east-observer-pricing", action="second", model=REVIEWER,
                 request="d", choice="approve")]
        check_models(votes, reports)
        for change in ({"query": "west_checkout"}, {"phase": "repair"}, {"model": REVIEWER}):
            with self.assertRaises(RuntimeError):
                check_models([dict(votes[0], **change)] + votes[1:], reports)
        for change in ({"request": "b"}, {"choice": "reject"}, {"model": PROPOSER},
                       {"target": "west-observer-pricing"}):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                check_models(votes[:-1] + [dict(votes[-1], **change)], reports)
        with self.assertRaises(RuntimeError):
            check_models(votes[:-1], reports)

    def test_barrier_abort_does_not_mask_the_failed_lane(self):
        import threading
        from concurrent.futures import Future
        from distributed import collect
        left, right = Future(), Future()
        left.set_exception(threading.BrokenBarrierError())
        right.set_exception(TimeoutError("request deadline"))
        with self.assertRaisesRegex(TimeoutError, "request deadline"):
            collect({"east-": left, "west-": right})

    def test_temporary_read_failure_is_bounded_and_never_repeats_posts(self):
        from distributed import call
        from unittest.mock import Mock, patch
        failure = Mock(status=503)
        failure.read.return_value = b'{"error":{"code":"timeout"}}'
        ok = Mock(status=200)
        ok.read.return_value = b'{"id":"w"}'
        with patch("distributed.http.client.HTTPConnection") as conn, patch("distributed.time.sleep"):
            response = conn.return_value.getresponse
            response.side_effect = [failure, ok]
            self.assertEqual(call("http://127.0.0.1:1", "/api/works/w")["id"], "w")
            response.reset_mock()
            response.side_effect = [failure] * 4
            with self.assertRaises(RuntimeError):
                call("http://127.0.0.1:1", "/api/works/w")
            self.assertEqual(response.call_count, 3)
            response.reset_mock()
            with self.assertRaises(RuntimeError):
                call("http://127.0.0.1:1", "/api/works", body={})
            self.assertEqual(response.call_count, 1)

    def test_validating_action_does_not_replace_the_correction_id(self):
        from distributed import validate
        from unittest.mock import Mock, patch
        report = dict(key="pricing", work="incident", repair_id="fix", traffic=[dict(at=2, status=200)],
                      accepted={"verdict": "passed"}, receipt=dict(claim="claim", breach={"ratio": 1},
                      action_id="a", trials=[]))
        for version, stages in enumerate([("initial", "baseline", "fault"), ("mitigated", "recovery"),
                                          ("corrected", "return", "repeat", "restored")]):
            report[stages[0]] = dict(uid="uid", version=str(version))
            for stage in stages[1:]:
                report[stage] = [dict(version=str(version), at=1)]
        client = Mock()
        client.get.return_value = {"items": [dict(type="work.lifecycle", payload={"phase": "observed"})]}
        actions = [dict(action=dict(id="a", inspect={"observed_version": v}), outcome={}) for v in ("1", "2")]
        with patch("proof.action_evidence", side_effect=actions), patch("proof.check_trials"), patch("proof.check_replay"):
            validate(client, "west-", report)
        client.get.assert_called_once_with("fix", "/events?limit=1000")
        self.assertEqual(report["repair_id"], "fix")
