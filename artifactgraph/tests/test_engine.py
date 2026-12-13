from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest

from artifactgraph import PipelineError, run_pipeline


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="artifactgraph-test-")
        self.root = Path(self.temporary.name)
        self.workspace = self.root / "source"
        self.workspace.mkdir()
        self.output, self.cache = self.root / "out", self.root / "cache"
        self.manifest = self.root / "pipeline.json"
        (self.workspace / "a.jsonl").write_text('{"z":2,"a":1}\n')
        (self.workspace / "b.jsonl").write_text('{"b":3}\n')
        self.tasks = [
            {"id": "a", "inputs": ["a.jsonl"], "operation": "normalize_jsonl", "output": "clean/a.jsonl"},
            {"id": "b", "inputs": ["b.jsonl"], "operation": "normalize_jsonl", "output": "clean/b.jsonl"},
            {"id": "merged", "deps": ["a", "b"], "operation": "merge_jsonl", "output": "merged.jsonl"},
            {"id": "digest", "deps": ["merged"], "operation": "sha256", "output": "digest.json"},
            {"id": "report", "deps": ["a", "b", "merged", "digest"], "operation": "report", "output": "report.json"},
        ]
        self.write_manifest()

    def tearDown(self):
        self.temporary.cleanup()

    def write_manifest(self):
        self.manifest.write_text(json.dumps({"tasks": self.tasks}))

    def run_pipeline(self, **kwargs):
        return run_pipeline(self.manifest, workspace=self.workspace, output=self.output,
                            cache=self.cache, **kwargs)

    def test_diamond_executes_real_outputs_and_warm_run_reuses_all(self):
        cold = self.run_pipeline(workers=3)
        self.assertEqual(cold["executed"], 5)
        self.assertEqual((self.output / "merged.jsonl").read_text(), '{"a":1,"z":2}\n{"b":3}\n')
        report = json.loads((self.output / "report.json").read_text())
        self.assertEqual(len(report["files"]), 4)
        warm = self.run_pipeline(workers=2)
        self.assertEqual(warm["cache_hits"], 5)
        self.assertEqual(warm["executed"], 0)
        uncached = self.run_pipeline(no_cache=True)
        self.assertEqual(uncached["executed"], 5)
        self.assertEqual([r["sha256"] for r in cold["results"]], [r["sha256"] for r in uncached["results"]])

    def test_changed_content_with_preserved_mtime_invalidates_exact_descendants(self):
        self.run_pipeline()
        path = self.workspace / "a.jsonl"
        previous = path.stat()
        path.write_text('{"z":9,"a":1}\n')
        os.utime(path, ns=(previous.st_atime_ns, previous.st_mtime_ns))
        report = self.run_pipeline()
        rebuilt = {row["id"] for row in report["results"] if not row["cache_hit"]}
        self.assertEqual(rebuilt, {"a", "merged", "digest", "report"})

    def test_same_content_changed_mtime_remains_a_hit(self):
        self.run_pipeline()
        path = self.workspace / "a.jsonl"
        previous = path.stat()
        os.utime(path, ns=(previous.st_atime_ns, previous.st_mtime_ns + 1000000000))
        self.assertEqual(self.run_pipeline()["cache_hits"], 5)

    def test_stricter_record_limit_cannot_be_bypassed_by_warm_cache(self):
        self.run_pipeline()
        with self.assertRaisesRegex(PipelineError, "record exceeds"):
            self.run_pipeline(max_record_bytes=4)

    def test_corrupt_blob_is_recomputed_and_never_reused(self):
        first = self.run_pipeline()
        a = first["results"][0]
        (self.cache / "blobs" / a["sha256"]).write_bytes(b"corrupt")
        second = self.run_pipeline()
        self.assertFalse(second["results"][0]["cache_hit"])
        self.assertEqual(second["results"][0]["sha256"], a["sha256"])
        self.assertEqual((self.output / "clean/a.jsonl").read_text(), '{"a":1,"z":2}\n')

    def test_corrupt_manifest_is_a_miss(self):
        first = self.run_pipeline()
        key = first["results"][0]["key"]
        (self.cache / "actions" / f"{key}.json").write_text('{"broken":')
        self.assertFalse(self.run_pipeline()["results"][0]["cache_hit"])

    def test_action_metadata_swapped_between_valid_objects_is_a_miss(self):
        first = self.run_pipeline()
        a, b = first["results"][:2]
        manifests = self.cache / "actions"
        (manifests / (a["key"] + ".json")).write_bytes((manifests / (b["key"] + ".json")).read_bytes())
        second = self.run_pipeline()
        self.assertFalse(second["results"][0]["cache_hit"])
        self.assertEqual(second["results"][0]["sha256"], a["sha256"])
        self.assertEqual((self.output / "clean/a.jsonl").read_text(), '{"a":1,"z":2}\n')

    def test_output_aliases_are_rejected_on_all_filesystems(self):
        for a, b in (("Clean/A", "clean/a"), ("Clean/A", "clean/a/child"),
                     ("caf\u00e9", "cafe\u0301"), ("a", ".ARTIFACTGRAPH.LOCK")):
            with self.subTest(a=a, b=b):
                self.tasks[0]["output"], self.tasks[1]["output"] = a, b
                self.write_manifest()
                with self.assertRaisesRegex(PipelineError, "outputs"):
                    self.run_pipeline()
                self.assertFalse(self.output.exists())

    def test_manifest_must_not_be_an_output(self):
        self.output.mkdir()
        self.manifest = self.output / "report.json"
        self.write_manifest()
        before = self.manifest.read_bytes()
        with self.assertRaisesRegex(PipelineError, "manifest"):
            self.run_pipeline()
        self.assertEqual(self.manifest.read_bytes(), before)

    def test_execution_report_cannot_overwrite_source_or_generated_file(self):
        source = self.workspace / "a.jsonl"
        before = source.read_bytes()
        for report in (source, self.manifest, self.output / "report.json", self.cache / "actions" / "oops"):
            with self.subTest(report=report):
                result = subprocess.run([sys.executable, "-m", "artifactgraph", str(self.manifest),
                    "--workspace", str(self.workspace), "--output", str(self.output),
                    "--cache", str(self.cache), "--report", str(report)],
                    text=True, capture_output=True, timeout=20)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn("execution report", result.stderr)
                self.assertEqual(source.read_bytes(), before)
                self.assertFalse(self.output.exists())

    def test_cycle_is_rejected_before_execution(self):
        self.tasks[0]["deps"] = ["merged"]
        self.write_manifest()
        with self.assertRaisesRegex(PipelineError, "cycle"):
            self.run_pipeline()
        self.assertFalse(self.output.exists())

    def test_missing_dependency_is_rejected(self):
        self.tasks[0]["deps"] = ["absent"]
        self.write_manifest()
        with self.assertRaisesRegex(PipelineError, "unknown dependency"):
            self.run_pipeline()

    def test_colliding_and_nested_outputs_are_rejected(self):
        for value in ("clean/a.jsonl", "clean", "clean/a.jsonl/nested"):
            with self.subTest(value=value):
                self.tasks[1]["output"] = value
                self.write_manifest()
                with self.assertRaisesRegex(PipelineError, "outputs"):
                    self.run_pipeline()

    def test_path_traversal_absolute_and_symlink_inputs_are_rejected(self):
        for value in ("../a.jsonl", "/tmp/a.jsonl", "clean/../a.jsonl"):
            self.tasks[0]["inputs"] = [value]
            self.write_manifest()
            with self.assertRaises(PipelineError):
                self.run_pipeline()
        (self.workspace / "alias.jsonl").symlink_to(self.workspace / "b.jsonl")
        self.tasks[0]["inputs"] = ["alias.jsonl"]
        self.write_manifest()
        with self.assertRaisesRegex(PipelineError, "symlink"):
            self.run_pipeline()

    def test_output_symlink_cannot_escape(self):
        self.output.mkdir()
        outside = self.root / "outside"
        outside.mkdir()
        (self.output / "clean").symlink_to(outside, target_is_directory=True)
        with self.assertRaisesRegex(PipelineError, "symlink"):
            self.run_pipeline()
        self.assertEqual(list(outside.iterdir()), [])

    def test_invalid_json_duplicate_keys_and_non_finite_values_fail(self):
        for record in ('{"x":1,"x":2}\n', '{"x":NaN}\n', '{oops}\n', '[]\n', '\n'):
            (self.workspace / "a.jsonl").write_text(record)
            with self.subTest(record=record):
                with self.assertRaises(PipelineError):
                    self.run_pipeline()

    def test_record_input_output_and_cache_caps_refuse_work(self):
        for options in ({"max_record_bytes": 4}, {"max_input_bytes": 4},
                        {"max_output_bytes": 4}, {"cache_bytes": 4}):
            with self.subTest(options=options):
                with self.assertRaises(PipelineError):
                    self.run_pipeline(**options)

    def test_merge_order_is_semantic_and_part_of_cache_identity(self):
        self.run_pipeline()
        self.tasks[2]["deps"] = ["b", "a"]
        self.write_manifest()
        report = self.run_pipeline()
        self.assertFalse(report["results"][2]["cache_hit"])
        self.assertTrue((self.output / "merged.jsonl").read_text().startswith('{"b":3}'))

    def test_blob_publication_crash_does_not_create_a_false_hit(self):
        self.tasks = [self.tasks[0]]
        self.write_manifest()
        env = dict(os.environ, ARTIFACTGRAPH_FAULT="after_blob_publish")
        result = subprocess.run([sys.executable, "-m", "artifactgraph", str(self.manifest),
            "--workspace", str(self.workspace), "--output", str(self.output),
            "--cache", str(self.cache)], env=env, text=True, capture_output=True, timeout=20)
        self.assertEqual(result.returncode, -signal.SIGKILL, result.stderr)
        self.assertEqual(list((self.cache / "actions").glob("*.json")), [])
        recovered = self.run_pipeline()
        self.assertEqual(recovered["executed"], 1)
        self.assertEqual(self.run_pipeline()["cache_hits"], 1)
        self.assertEqual(list(self.output.glob(".artifactgraph-stage-*")), [])


if __name__ == "__main__":
    unittest.main()
