from pathlib import Path
import tempfile
import unittest

from proof.faults import POINTS, exercise


class ProcessCrashTests(unittest.TestCase):
    def test_each_transaction_boundary_survives_a_real_kill(self):
        with tempfile.TemporaryDirectory(prefix="leasequeue-fault-test-") as directory:
            for point in POINTS:
                with self.subTest(point=point):
                    report = exercise(point, Path(directory))
                    self.assertTrue(report["passed"])


if __name__ == "__main__":
    unittest.main()
