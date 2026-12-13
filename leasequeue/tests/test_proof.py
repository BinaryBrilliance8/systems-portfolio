import argparse
import unittest
import subprocess
import sys
from pathlib import Path

from proof.queue import _validate


class BenchmarkInputTests(unittest.TestCase):
    def test_optimized_python_cannot_skip_proof_checks(self):
        for module in ("proof.queue", "proof.faults"):
            child = subprocess.run([sys.executable, "-O", "-m", module],
                                   cwd=Path(__file__).resolve().parents[1],
                                   capture_output=True, text=True, timeout=10)
            self.assertNotEqual(child.returncode, 0)
            self.assertIn("refuses Python -O", child.stderr)

    def test_excessive_workloads_fail_before_allocation(self):
        for fields in (
            dict(jobs=0, payload_bytes=1024, repeats=1),
            dict(jobs=100001, payload_bytes=1024, repeats=1),
            dict(jobs=100000, payload_bytes=65536, repeats=1),
            dict(jobs=1, payload_bytes=10, repeats=1),
            dict(jobs=1, payload_bytes=65537, repeats=1),
            dict(jobs=1, payload_bytes=1024, repeats=0),
            dict(jobs=1, payload_bytes=1024, repeats=21),
        ):
            with self.subTest(**fields):
                with self.assertRaises(ValueError):
                    _validate(argparse.Namespace(**fields))


if __name__ == "__main__":
    unittest.main()
