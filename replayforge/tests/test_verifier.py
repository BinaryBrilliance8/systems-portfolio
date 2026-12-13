import contextlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


class VerificationReportTests(unittest.TestCase):
    def test_failed_run_replaces_previous_success_status(self):
        root = Path(__file__).resolve().parents[1]
        spec = importlib.util.spec_from_file_location("replayforge_verifier", root / "verify.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            (output / "verification.json").write_text('{"status":"passed"}')
            failure = subprocess.CompletedProcess([], 7, "", "controlled failing step")
            with patch.object(sys, "argv", ["verify.py", "--output", str(output)]), \
                 patch.object(module.subprocess, "run", return_value=failure), \
                 contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as stopped:
                    module.main()
            self.assertEqual(stopped.exception.code, 7)
            report = json.loads((output / "verification.json").read_text())
            self.assertEqual(report["status"], "failed")
            self.assertEqual(report["steps"][0]["returncode"], 7)


if __name__ == "__main__":
    unittest.main()
