import base64
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from touchstone_runner.limits import MAX_PAYLOAD
from touchstone_runner.session import OptimizerSession
from touchstone_runner.workspace import Workspace


class SessionTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.session = OptimizerSession(Workspace(self.root))
        self.addCleanup(self.session.close)

    def operate(self, **request):
        return json.loads(self.session.operate(json.dumps(request).encode("utf-8")))

    def cell(self, number, code, timeout=10000):
        return self.operate(kind="cell", code=code, cell_no=number, timeout_ms=timeout)

    def test_retry_recovers_a_cell_without_running_it_twice(self):
        with patch.dict(os.environ, RUNNER_TOKEN="callback-local-test-credential"):
            first = self.cell(
                1, "from pathlib import Path\nx=40\nPath('effect').write_text('once')\n"
                "import os\nprint('RUNNER_TOKEN' in os.environ)\nraise ValueError('repair me')"
            )
        self.assertEqual(first["error"], "ValueError: repair me")
        self.assertTrue(first["recoverable"])
        self.assertIn("False", first["stdout"])
        self.assertEqual(self.cell(2, "x += 2\nx")["output"], "42")
        self.assertEqual(self.cell(3, "Path('effect').unlink()")["exit_code"], 0)
        duplicate = self.cell(
            1, "from pathlib import Path\nx=40\nPath('effect').write_text('once')\n"
            "import os\nprint('RUNNER_TOKEN' in os.environ)\nraise ValueError('repair me')"
        )
        self.assertEqual(duplicate, first)
        self.assertFalse((self.root / "effect").exists())
        self.assertIn("different", self.cell(1, "x = -1")["error"])

    def test_timeout_disallows_new_cells_and_keeps_previous_checkpoint(self):
        self.assertEqual(self.cell(1, "open('checkpoint', 'wb').write(b'keep')")["exit_code"], 0)
        timeout = self.cell(2, "import time\ntime.sleep(10)", timeout=200)
        self.assertEqual(timeout["error"], "Cell deadline exceeded")
        self.assertFalse(timeout["recoverable"])
        self.assertIn("unavailable", self.cell(3, "open('unexpected','w').close()")["error"])
        self.assertEqual(
            self.operate(kind="snapshot")["files"],
            {"checkpoint": base64.b64encode(b"keep").decode("ascii")},
        )

    def test_complete_logs_within_message_limit_and_reject_an_oversize_transcript(self):
        text = "x" * (32 * 1024)
        result = self.cell(
            1,
            f"import os\nprint('x' * {len(text)})\n"
            "assert os.write(1, b'native stdout\\n') == 14\n"
            "assert os.write(2, b'native stderr\\n') == 14",
        )
        self.assertEqual(result["stdout"], text + "\nnative stdout\n")
        self.assertEqual(result["stderr"], "native stderr\n")
        self.assertEqual(result["exit_code"], 0)
        result = self.cell(2, f"print('x' * {MAX_PAYLOAD})")
        self.assertIn("exceeds the Runner message limit", result["error"])
        self.assertEqual(result["exit_code"], 1)
        self.assertFalse(result["recoverable"])
        self.assertGreater(len(result["stdout"]), 0)
        self.assertLess(len(result["stdout"]), MAX_PAYLOAD)
        self.assertIn("unavailable", self.cell(3, "1")["error"])

    def test_file_exchange_does_not_follow_links_or_partially_decode_bad_batches(self):
        with tempfile.TemporaryDirectory() as outside:
            target = Path(outside) / "protected"
            target.write_text("secret", encoding="utf-8")
            (self.root / "link").symlink_to(outside, target_is_directory=True)
            reading = self.operate(kind="files", read_files=["link/protected"])
            self.assertEqual(reading["exit_code"], 1)
            writing = self.operate(kind="files", files={"link/protected": "d3JpdGU="})
            self.assertEqual(writing["exit_code"], 1)
            self.assertEqual(target.read_text(encoding="utf-8"), "secret")
            self.assertEqual(self.operate(kind="snapshot")["exit_code"], 1)
            bad = self.operate(kind="files", files={"first": "d3JpdGU=", "second": "%%%"})
            self.assertEqual(bad["exit_code"], 1)
            self.assertFalse((self.root / "first").exists())
