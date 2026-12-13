import hashlib
import fcntl
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from replayforge import PublicationUncertain, compile_snapshot, read_manifest
from replayforge.core import BudgetExceeded


def event(entity="a", version=1, event_id="x", op="upsert", payload=None):
    return dict(entity_id=entity, version=version, event_id=event_id, op=op,
                payload={} if payload is None else payload)


def oracle(events):
    groups = {}
    for row in events:
        identity = row["entity_id"], row["version"], row["event_id"]
        groups.setdefault(identity, {})[json.dumps([row["op"], row.get("payload", {})], sort_keys=True)] = row
    latest = {}
    for identity, variants in groups.items():
        if len(variants) != 1:
            continue
        entity_id = identity[0]
        if entity_id not in latest or identity[1:] > latest[entity_id][0]:
            latest[entity_id] = identity[1:], next(iter(variants.values()))
    return [{"entity_id": entity_id, "version": row["version"], "event_id": row["event_id"],
             "payload": row.get("payload", {})}
            for entity_id, (_, row) in sorted(latest.items()) if row["op"] == "upsert"]


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.base = Path(self.temp.name)
        self.source = self.base / "events.jsonl"
        self.output = self.base / "out"

    def tearDown(self):
        self.temp.cleanup()

    def write(self, rows):
        self.source.write_text("".join(json.dumps(row) + "\n" for row in rows))

    def rows(self, report):
        return [json.loads(line) for line in (self.output / report["snapshot"]).read_text().splitlines()]

    def test_shuffled_duplicates_conflicts_tombstones_match_independent_oracle(self):
        rows = [event("a", 1, "old", payload={"v": 1}), event("a", 2, "new", payload={"v": 2}),
                event("b", 1), event("b", 2, "delete", "delete"),
                event("c", 1, "ok", payload={"v": 1}), event("c", 2, "conflict", payload={"v": 2}),
                event("c", 2, "conflict", payload={"v": 3})]
        rows.extend([rows[1], rows[1], rows[4]])
        expected = oracle(rows)
        hashes = set()
        for seed in range(5):
            random.Random(seed).shuffle(rows)
            self.write(rows)
            report = compile_snapshot(self.source, self.output, chunk_records=2, fan_in=2)
            self.assertEqual(self.rows(report), expected)
            hashes.add(report["snapshot_sha256"])
            self.assertEqual(report["counts"]["conflicting_groups"], 1)
            self.assertEqual(report["counts"]["tombstones"], 1)
        self.assertEqual(len(hashes), 1)

    def test_multilevel_merge_matches_oracle(self):
        rows = [event(str(i % 17), i // 17, str(i), payload={"v": i}) for i in range(300)]
        random.Random(8).shuffle(rows)
        self.write(rows)
        report = compile_snapshot(self.source, self.output, chunk_records=1, fan_in=2)
        self.assertEqual(self.rows(report), oracle(rows))
        self.assertEqual(report["run"]["initial_runs"], 300)
        self.assertGreater(report["run"]["merge_passes"], 1)

    def test_empty_and_all_deleted(self):
        for rows in ([], [event(op="delete")]):
            self.write(rows)
            self.assertEqual(self.rows(compile_snapshot(self.source, self.output)), [])

    def test_huge_line_drained_and_next_line_is_valid(self):
        valid = json.dumps(event()).encode() + b"\n"
        self.source.write_bytes(b"x" * 100000 + b"\n" + valid)
        report = compile_snapshot(self.source, self.output, max_record_bytes=256)
        self.assertEqual(report["counts"]["invalid_records"], 1)
        self.assertEqual(report["counts"]["live_entities"], 1)
        rejected = json.loads((self.output / report["quarantine"]).read_text())
        self.assertEqual(rejected["bytes"], 100001)

    def test_invalid_utf8_types_duplicate_keys_and_truncated_json_are_quarantined(self):
        invalid = [b"\xff\n", b"{\n", json.dumps(event(version=True)).encode() + b"\n",
                   b'{"entity_id":"a","entity_id":"b"}\n',
                   json.dumps(event(payload={"bad": float("nan")})).encode() + b"\n",
                   json.dumps(event(version=2**63)).encode() + b"\n",
                   json.dumps(event(version=-1)).encode() + b"\n"]
        self.source.write_bytes(b"".join(invalid))
        report = compile_snapshot(self.source, self.output)
        self.assertEqual(report["counts"]["invalid_records"], len(invalid))
        self.assertEqual(self.rows(report), [])

    def test_hot_conflicting_group_does_not_materialize_group(self):
        rows = [event(payload={"v": 1}) for _ in range(4000)] + [event(payload={"v": 2})]
        self.write(rows)
        report = compile_snapshot(self.source, self.output, chunk_records=64, fan_in=4)
        self.assertEqual(self.rows(report), [])
        self.assertEqual(report["counts"]["conflicting_records"], 4001)
        records = (self.output / report["quarantine"]).read_text().splitlines()
        self.assertEqual(len(records), 1)
        self.assertEqual(json.loads(records[0])["records"], 4001)

    def test_budget_failure_preserves_previous_publication(self):
        self.write([event()])
        compile_snapshot(self.source, self.output)
        previous = (self.output / "manifest.json").read_bytes()
        self.write([event(str(i), payload={"text": "x" * 200}) for i in range(100)])
        with self.assertRaises(BudgetExceeded):
            compile_snapshot(self.source, self.output, chunk_records=2, disk_budget_bytes=1024)
        self.assertEqual((self.output / "manifest.json").read_bytes(), previous)

    def test_valid_record_over_run_budget_is_fatal_not_quarantined(self):
        self.write([event()])
        compile_snapshot(self.source, self.output)
        previous = (self.output / "manifest.json").read_bytes()
        self.write([event(payload={"text": "x" * 2000})])
        with self.assertRaises(BudgetExceeded):
            compile_snapshot(self.source, self.output, run_bytes=1024)
        self.assertEqual((self.output / "manifest.json").read_bytes(), previous)

    def test_rerun_reuses_verified_immutable_generation(self):
        self.write([event()])
        first = compile_snapshot(self.source, self.output)
        second = compile_snapshot(self.source, self.output, chunk_records=1, fan_in=2)
        self.assertEqual(first["generation"], second["generation"])
        self.assertEqual(first["snapshot_sha256"], hashlib.sha256((self.output / first["snapshot"]).read_bytes()).hexdigest())

    def test_corrupted_existing_generation_is_detected(self):
        self.write([event()])
        report = compile_snapshot(self.source, self.output)
        (self.output / report["snapshot"]).write_text("corrupt")
        with self.assertRaisesRegex(RuntimeError, "integrity"):
            compile_snapshot(self.source, self.output)

    def test_fault_before_publish_preserves_old_pointer_and_retry_finishes(self):
        self.write([event()])
        first = compile_snapshot(self.source, self.output)
        previous = (self.output / "manifest.json").read_bytes()
        self.write([event("new", payload={"ok": True})])
        env = dict(os.environ, REPLAYFORGE_FAULT="before_publish")
        child = subprocess.run([sys.executable, "-m", "replayforge", str(self.source), "--output", str(self.output)],
                               cwd=Path(__file__).resolve().parents[1], env=env, capture_output=True, timeout=20)
        self.assertEqual(child.returncode, 86, child.stderr)
        self.assertEqual((self.output / "manifest.json").read_bytes(), previous)
        self.assertTrue((self.output / first["snapshot"]).exists())
        final = compile_snapshot(self.source, self.output)
        self.assertEqual(self.rows(final)[0]["entity_id"], "new")

    def test_invalid_configuration_rejected(self):
        self.write([])
        for options in ({"chunk_records": 0}, {"fan_in": 1}, {"fan_in": 1000}, {"run_bytes": True}):
            with self.assertRaises(ValueError):
                compile_snapshot(self.source, self.output, **options)
        self.output.mkdir(exist_ok=True)
        metadata = self.output / "manifest.json"
        metadata.write_text(json.dumps(event()) + "\n")
        with self.assertRaisesRegex(ValueError, "metadata"):
            compile_snapshot(metadata, self.output)

    def test_version_and_event_id_order_not_arrival_order(self):
        rows = [event(version=1, event_id="z", payload={"v": 9}),
                event(version=1, event_id="a", payload={"v": 1})]
        self.write(rows)
        self.assertEqual(self.rows(compile_snapshot(self.source, self.output))[0]["payload"], {"v": 9})

    def test_second_compiler_cannot_own_output(self):
        self.write([event()])
        self.output.mkdir()
        with (self.output / ".lock").open("a+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaisesRegex(RuntimeError, "another compiler"):
                compile_snapshot(self.source, self.output)

    def test_post_publish_sync_failure_is_explicitly_uncertain(self):
        from replayforge import core
        self.write([event()])
        original = compile_snapshot(self.source, self.output)
        self.write([event("new")])
        real_sync = core._fsync_directory
        def fail_final_sync(path):
            if path.resolve() == self.output.resolve():
                raise OSError("injected final directory sync failure")
            real_sync(path)
        with patch("replayforge.core._fsync_directory", side_effect=fail_final_sync):
            with self.assertRaises(PublicationUncertain):
                compile_snapshot(self.source, self.output)
        visible = read_manifest(self.output)
        self.assertNotEqual(visible["generation"], original["generation"])
        self.assertEqual(self.rows(visible)[0]["entity_id"], "new")


if __name__ == "__main__":
    unittest.main()
