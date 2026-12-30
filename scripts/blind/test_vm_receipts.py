import subprocess
import unittest
from unittest.mock import Mock, patch

from distributed import Client
from vmlab import receipts


class ReceiptTests(unittest.TestCase):
    def test_stream_replication_does_not_imply_readiness(self):
        from vmlab.partition import recovery_check
        leaders = {"jet-0": "jet-1"}
        ready = Mock(side_effect=[None, leaders, leaders])
        probe = Mock(side_effect=[subprocess.CalledProcessError(75, "jetprobe"), "three_unique"])
        report = {}
        self.assertIsNone(recovery_check(ready, probe, report))
        probe.assert_not_called()
        self.assertIsNone(recovery_check(ready, probe, report))
        self.assertEqual(len(report["unavailable_at"]), 1)
        self.assertNotIn("readback", report)
        self.assertEqual(recovery_check(ready, probe, report), leaders)
        self.assertEqual(report["readback"], "three_unique")
        with self.assertRaises(subprocess.CalledProcessError):
            recovery_check(lambda: leaders, Mock(side_effect=subprocess.CalledProcessError(1, "jetprobe")), {})
        with self.assertRaises(RuntimeError):
            recovery_check(lambda: leaders, lambda _: "", {})

    def setUp(self):
        self.client = Client("http://127.0.0.1:1234", "secret", "http://127.0.0.1:2345")
        self.row = 'work1|sha256:' + 'f' * 64
        self.key = "a" * 32

    def test_no_ack_read_and_one_persistent_receipt(self):
        sql = Mock(return_value=self.row)
        with patch("distributed.http.client.HTTPConnection") as connect, patch(
                "vmlab.receipts.call", return_value={"id": "work1"}) as call, patch(
                    "vmlab.receipts.exchange", return_value=(422, b'{"error":"idempotency_conflict"}')) as conflict:
            result = receipts.submit(self.client, sql, self.key)
            session = connect.return_value
            session.getresponse.assert_not_called()
            session.close.assert_called_once()
            self.assertEqual(session.request.call_args.kwargs["headers"]["Idempotency-Key"], self.key)
            self.assertEqual(call.call_args.args[0], self.client.api)
            self.assertNotEqual(conflict.call_args.args[3], call.call_args.args[3])
            self.assertEqual(conflict.call_args.args[-1], self.key)
            self.assertEqual(sql.call_count, 2)
            self.assertEqual(result["work"], "work1")

    def test_reject_missing_duplicate_changed_or_ambiguous_response(self):
        rejected = b'{"error":"idempotency_conflict"}'
        for row, status, body in [(self.row + "\n" + self.row, 422, rejected), ("work1|", 422, rejected),
                                  (self.row, 200, b'{}'), (self.row, 422, b'{"error":"invalid"}'),
                                  (self.row[:-1] + 'e', 422, rejected)]:
            with patch("distributed.http.client.HTTPConnection"), patch("vmlab.receipts.call",
                     return_value={"id": "work1"}), patch("vmlab.receipts.exchange", return_value=(status, body)):
                with self.assertRaises(RuntimeError):
                    receipts.submit(self.client, Mock(side_effect=[self.row, row]), self.key)

    def test_reject_untrusted_targets_or_keys(self):
        sql = Mock()
        with self.assertRaises(ValueError):
            receipts.submit(self.client, sql, "'")
        with self.assertRaises(RuntimeError):
            receipts.submit(Client("https://outside", "test"), sql, self.key)
        sql.assert_not_called()

    def test_after_dedup_requires_original_receipt_and_unchanged_timeline(self):
        first = dict(id="wake", attempts=1, published=False, status="WAITING", timeline="first", actions=0)
        second = dict(first, published=True, attempts=3)
        receipts.verify_replay(first, second, 301)
        for previous, latest, interval in [(first, second, 120), (dict(first, published=True), second, 301),
                                           (first, dict(second, attempts=1), 301),
                                           (first, dict(second, timeline="changed"), 301),
                                           (first, dict(second, id="new"), 301),
                                           (first, dict(second, actions=1), 301)]:
            with self.assertRaises(RuntimeError):
                receipts.verify_replay(previous, latest, interval)
