"""Independent checks for the benchmark and spill accounting."""
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from proof.stress import encode, measure, sqlite_oracle, validate
from replayforge import compile_snapshot


class StressTests(unittest.TestCase):
    def test_exact_spill_counters_across_overlapping_runs(self):
        # Four equal-length initial runs. With fan-in two, each record is written
        # once initially, once at level 1 and once at level 2. During the last
        # carry, both inputs and the complete level-2 output are live.
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "events.jsonl"
            rows = [{"entity_id": "é", "version": i, "event_id": "x",
                     "op": "upsert", "payload": {"i": i}} for i in range(4)]
            source.write_bytes(b"invalid\n" + b"".join(map(encode, rows)))
            result = compile_snapshot(source, root / "out", chunk_records=1, fan_in=2)
            size = len('["é",0,"x","upsert",{"i":0}]\n'.encode())
            run = result["run"]
            self.assertEqual(run["initial_runs"], 4)
            self.assertEqual(run["largest_initial_run_bytes"], size)
            self.assertEqual(run["total_spill_bytes_written"], 12 * size)
            self.assertEqual(run["peak_live_spill_bytes"], 8 * size)
            self.assertGreater(run["peak_generated_file_bytes"], run["peak_live_spill_bytes"])

    def test_skewed_input_hits_cap_and_preserves_superseding_version(self):
        result = measure(12_000, 100, run_mib=1, hot_percent=90)
        self.assertEqual(result["sqlite_oracle"]["first_key_rows"], 10_800)
        self.assertEqual(result["sqlite_oracle"]["rows_checked"], 12_000)
        self.assertGreater(result["run"]["initial_runs"], 1)
        self.assertLessEqual(result["run"]["largest_initial_run_bytes"], 1024**2)
        self.assertEqual(result["observed_snapshot_sha256"], result["sqlite_oracle"]["snapshot_sha256"])
        self.assertGreater(result["peak_process_rss_bytes"], 0)

    def test_uniform_fixture_matches_both_oracles(self):
        result = measure(109, 10)
        self.assertEqual(result["sqlite_oracle"]["first_key_rows"], 11)
        self.assertEqual(result["observed_snapshot_sha256"], result["sqlite_oracle"]["analytic_snapshot_sha256"])

    def test_sqlite_handles_late_updates_tied_versions_and_payload_changes(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            rows = [{"entity_id": "e000000", "version": version, "event_id": name,
                     "payload": {"i": index}, "op": "upsert"}
                    for index, (version, name) in enumerate([(1, "z"), (2, "a"), (2, "b"), (1, "c")])]
            source = root / "source"
            source.write_bytes(b"".join(map(encode, rows)))
            result = sqlite_oracle(source, root / "oracle.sqlite")
            winner = {k: v for k, v in rows[2].items() if k != "op"}
            self.assertEqual(result["snapshot_sha256"], hashlib.sha256(encode(winner)).hexdigest())

    def test_disagreement_aborts_measurement(self):
        with patch("proof.stress.sqlite_oracle", return_value={
                "rows_checked": 100, "entities": 10, "first_key_rows": 10, "snapshot_sha256": "incorrect"}):
            with self.assertRaisesRegex(RuntimeError, "snapshot disagreement"):
                measure(100, 10)

    def test_impossible_workloads_refused_before_generation(self):
        for args in [(0, 1, 8, 0), (10, 1, 8, 90), (100, 15, 8, 90),
                     (100, 10, 0, 0), (100, 10, 8, 100), (100, 10, True, 0)]:
            with self.subTest(args=args), self.assertRaises(ValueError):
                validate(*args)


if __name__ == "__main__":
    unittest.main()
