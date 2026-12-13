"""Stream one million updates and verify the published snapshot analytically."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import platform
import resource
import shutil
import sys
import tempfile
import time

from replayforge import compile_snapshot, read_manifest


def encode(value: dict) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def event(index: int, entities: int) -> dict:
    # Descending versions ensure that last-arrival-wins would produce the wrong result.
    return {"entity_id": f"e{index % entities:06d}", "version": index // entities,
            "event_id": f"c{index:09d}", "payload": {"index": index}}


def digest_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def measure(rows: int, entities: int) -> dict:
    if not 1 <= entities <= rows <= 1_000_000:
        raise ValueError("require 1 <= entities <= rows <= 1,000,000")
    with tempfile.TemporaryDirectory(prefix="replayforge-stress-") as directory:
        root = Path(directory)
        if shutil.disk_usage(root).free < rows * 400 + 16 * 1024**2:
            raise RuntimeError("insufficient temporary disk headroom for the stress fixture")
        source, output = root / "input.jsonl", root / "out"
        with source.open("wb") as stream:
            for index in range(rows - 1, -1, -1):
                stream.write(encode({**event(index, entities), "op": "upsert"}))
        # The highest version per key follows from modular arithmetic. This
        # independent oracle never retains the full fixture or a winners table.
        expected = hashlib.sha256()
        for key in range(entities):
            latest = key + (rows - 1 - key) // entities * entities
            expected.update(encode(event(latest, entities)))
        started = time.perf_counter()
        report = compile_snapshot(source, output, chunk_records=256,
                                  run_bytes=1024**2, fan_in=16)
        elapsed = time.perf_counter() - started
        manifest = read_manifest(output)
        actual = digest_file(output / manifest["snapshot"])
        if actual != expected.hexdigest() or actual != manifest["snapshot_sha256"]:
            raise RuntimeError("snapshot digest disagrees with analytic oracle or published manifest")
        if manifest["counts"]["live_entities"] != entities or manifest["counts"]["valid_records"] != rows:
            raise RuntimeError("input or output cardinality differs from the fixture")
        if manifest["input_sha256"] != digest_file(source) or (output / manifest["quarantine"]).stat().st_size:
            raise RuntimeError("input hash changed or the clean fixture produced quarantined rows")
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        project = Path(__file__).resolve().parents[1]
        return {"status": "passed", "input_records": rows, "live_entities": entities,
                "input_bytes": source.stat().st_size, "input_sha256": manifest["input_sha256"],
                "expected_snapshot_sha256": expected.hexdigest(), "observed_snapshot_sha256": actual,
                "workload": "all upserts in descending version order, round-robin entity IDs",
                "elapsed_seconds": elapsed, "run": report["run"],
                "peak_process_rss_bytes": int(rss if sys.platform == "darwin" else rss * 1024),
                "memory_scope": "one process including fixture generation and streaming oracle",
                "environment": {"python": sys.version, "os": platform.platform()},
                "source_sha256": {str(p.relative_to(project)): digest_file(p)
                                  for p in [Path(__file__).resolve(), project / "replayforge/core.py"]},
                "claim": "single stress observation with no speedup comparison"}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--entities", type=int, default=10_000)
    parser.add_argument("--output", type=Path, default=Path("results/local/stress100x.json"))
    args = parser.parse_args()
    report = measure(args.rows, args.entities)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
