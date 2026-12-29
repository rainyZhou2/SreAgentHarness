from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import postgres_failover as drill


class CleanupTests(unittest.TestCase):
    def test_attempts_all_stops_and_preserves_uncertain_state(self):
        stopped = []

        def stop(node):
            stopped.append(node.name)
            if node.name == "rebuilt":
                raise TimeoutError("stop")

        with tempfile.TemporaryDirectory() as parent, patch.object(drill.Node, "stop", stop), \
                patch.object(drill, "run", side_effect=RuntimeError("start")), \
                patch.object(drill.tempfile, "mkdtemp", return_value=str(Path(parent) / "run")):
            scratch = Path(parent) / "run"
            scratch.mkdir()
            with self.assertRaises(TimeoutError):
                drill.local_drill(Path("harness"))
            self.assertEqual(stopped, ["rebuilt", "replica", "original"])
            self.assertTrue(scratch.is_dir())


class PromotionTests(unittest.TestCase):
    def test_never_promotes_until_old_writer_proven_down(self):
        with tempfile.TemporaryDirectory() as root, patch.object(drill, "run") as run:
            primary, candidate = [drill.Node(Path(root), name) for name in ("old", "standby")]
            primary.data.mkdir()
            (primary.data / "postmaster.pid").touch()
            with self.assertRaisesRegex(RuntimeError, "old writer"):
                candidate.promote_after(primary, crash=True)
            self.assertEqual(len(run.call_args_list), 1)
            self.assertIn("immediate", run.call_args.args)
            self.assertIn("stop", run.call_args.args)

    def test_rejects_stale_replica(self):
        with tempfile.TemporaryDirectory() as root, patch.object(drill, "run") as run:
            primary, candidate = [drill.Node(Path(root), name) for name in ("old", "standby")]
            with patch.object(candidate, "sql", return_value="f"):
                with self.assertRaisesRegex(RuntimeError, "checkpoint"):
                    candidate.promote_after(primary, crash=False, checkpoint="0/100")
            run.assert_not_called()
