import unittest

from proof.benchmark import benchmark


class BenchmarkTests(unittest.TestCase):
    def test_small_workload_checks_oracle_and_invalidation(self):
        report = benchmark(rows=4, repeats=1, workers=2)
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["summary"]["warm_cache"]["executed_actions"], [0])
        self.assertEqual(report["summary"]["changed_input"]["executed_actions"], [4])

    def test_invalid_workload_refused(self):
        for kwargs in ({"rows": 0}, {"rows": 10001}, {"repeats": 0}, {"workers": 17}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                benchmark(**kwargs)
