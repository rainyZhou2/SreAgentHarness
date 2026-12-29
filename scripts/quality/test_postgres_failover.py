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
