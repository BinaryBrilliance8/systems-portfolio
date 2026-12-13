"""Measure a clean update stream and verify every winner with SQLite."""
from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time

from replayforge import read_manifest

MIB = 1024**2
PROJECT = Path(__file__).resolve().parents[1]


def encode(value: dict) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def event(index: int, entities: int, hot_percent: int = 0) -> dict:
    key = index % entities
    version = index // entities
    if hot_percent:
        # Evenly intersperse exactly floor(n * percent / 100) hot-key records
        # across n input rows. Some hot versions tie, exercising event-ID order.
        previous = index * hot_percent // 100
        hot = (index + 1) * hot_percent // 100 > previous
        key = 0 if hot else 1 + (index - previous) % (entities - 1)
        version = index // 2
    return {"entity_id": f"e{key:06d}", "version": version,
            "event_id": f"c{index:09d}", "payload": {"index": index, "tag": "x" * 64}}


def digest_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def sqlite_oracle(source: Path, database: Path) -> dict:
    """Re-read actual upserts. Keep the greatest (version, event_id) in SQL."""
    def updates():
        with source.open("rb") as stream:
            for raw in stream:
                row = json.loads(raw)
                if row["op"] != "upsert":
                    raise ValueError("stress oracle expects the upsert-only fixture")
                yield (row["entity_id"], row["version"], row["event_id"],
                       json.dumps(row["payload"], sort_keys=True, separators=(",", ":")))

    expected = hashlib.sha256()
    with closing(sqlite3.connect(database)) as db:
        db.execute("""CREATE TABLE winners (
            entity_id TEXT PRIMARY KEY, version INTEGER NOT NULL, event_id TEXT NOT NULL,
            payload TEXT NOT NULL, seen INTEGER NOT NULL
        ) WITHOUT ROWID""")
        with db:
            db.executemany("""INSERT INTO winners VALUES (?, ?, ?, ?, 1)
                ON CONFLICT(entity_id) DO UPDATE SET
                  version = max(version, excluded.version),
                  event_id = CASE WHEN (excluded.version, excluded.event_id) > (version, event_id)
                                  THEN excluded.event_id ELSE event_id END,
                  payload = CASE WHEN (excluded.version, excluded.event_id) > (version, event_id)
                                  THEN excluded.payload ELSE payload END,
                  seen = seen + 1""", updates())
        count, rows = db.execute("SELECT count(*), sum(seen) FROM winners").fetchone()
        hot_count = db.execute("SELECT seen FROM winners WHERE entity_id='e000000'").fetchone()[0]
        for entity, version, ident, payload in db.execute(
                "SELECT entity_id, version, event_id, payload FROM winners ORDER BY entity_id"):
            expected.update(encode({"entity_id": entity, "version": version,
                                    "event_id": ident, "payload": json.loads(payload)}))
    return {"snapshot_sha256": expected.hexdigest(), "entities": count, "rows_checked": rows,
            "first_key_rows": hot_count, "database_bytes": database.stat().st_size}


def validate(rows: int, entities: int, run_mib: int, hot_percent: int) -> None:
    if any(type(x) is not int for x in (rows, entities, run_mib, hot_percent)):
        raise ValueError("rows, entities, run_mib and hot_percent must be integers")
    if not 1 <= entities <= rows <= 1_000_000:
        raise ValueError("require 1 <= entities <= rows <= 1,000,000")
    if not 1 <= run_mib <= 64 or not 0 <= hot_percent <= 99:
        raise ValueError("run_mib must be 1..64 and hot_percent must be 0..99")
    hot_count = rows * hot_percent // 100
    if hot_percent and (entities < 2 or not 1 <= hot_count <= rows - entities + 1):
        raise ValueError("skew needs at least two entities, a hot row and one row per remaining key")


def measure(rows: int, entities: int, run_mib: int = 8, hot_percent: int = 0) -> dict:
    validate(rows, entities, run_mib, hot_percent)
    started = time.perf_counter()
    with tempfile.TemporaryDirectory(prefix="replayforge-stress-") as directory:
        root = Path(directory)
        if shutil.disk_usage(root).free < rows * 600 + entities * 500 + 16 * MIB:
            raise RuntimeError("insufficient temporary disk headroom for stress test")
        source, output = root / "input.jsonl", root / "out"
        with source.open("wb") as stream:
            for index in range(rows - 1, -1, -1):
                stream.write(encode({**event(index, entities, hot_percent), "op": "upsert"}))
        generated = time.perf_counter()
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        env.pop("REPLAYFORGE_FAULT", None)
        proc = subprocess.run([sys.executable, "-m", "proof.stress_child", str(root), str(run_mib * MIB)],
                              cwd=PROJECT, env=env, timeout=600, capture_output=True, text=True)
        if proc.returncode:
            raise RuntimeError(f"compiler child exited {proc.returncode}\n{proc.stderr}")
        report = json.loads(proc.stdout)
        run = report["run"]
        if run["run_bytes"] != run_mib * MIB or not 0 < run["largest_initial_run_bytes"] <= run_mib * MIB:
            raise RuntimeError("initial run byte constraint failed")
        if not (run["largest_initial_run_bytes"] <= run["peak_live_spill_bytes"]
                <= run["total_spill_bytes_written"]):
            raise RuntimeError("inconsistent spill accounting")
        manifest = read_manifest(output)
        snapshot = output / manifest["snapshot"]
        quarantine = output / manifest["quarantine"]
        actual = digest_file(snapshot)
        if digest_file(source) != manifest["input_sha256"]:
            raise RuntimeError("source digest changed")
        if quarantine.stat().st_size or digest_file(quarantine) != manifest["quarantine_sha256"]:
            raise RuntimeError("unexpected quarantine output")
        counts = manifest["counts"]
        if (counts["input_records"], counts["valid_records"], counts["live_entities"]) != (rows, rows, entities):
            raise RuntimeError("unexpected input or output cardinality")
        oracle_start = time.perf_counter()
        oracle = sqlite_oracle(source, root / "winners.sqlite")
        oracle["elapsed_seconds"] = time.perf_counter() - oracle_start
        if oracle["entities"] != entities or oracle["rows_checked"] != rows:
            raise RuntimeError("SQLite cardinality mismatch")
        expected_first = rows * hot_percent // 100 if hot_percent else (rows + entities - 1) // entities
        if oracle["first_key_rows"] != expected_first:
            raise RuntimeError("generator did not produce the requested skew")
        if actual != oracle["snapshot_sha256"] or actual != manifest["snapshot_sha256"]:
            raise RuntimeError(f"snapshot disagreement: published={actual}, "
                               f"manifest={manifest['snapshot_sha256']}, SQLite={oracle['snapshot_sha256']}")
        if not hot_percent:
            # Keep the independent closed-form check for the uniform fixture.
            expected = hashlib.sha256()
            for key in range(entities):
                latest = key + (rows - 1 - key) // entities * entities
                expected.update(encode(event(latest, entities)))
            if expected.hexdigest() != actual:
                raise RuntimeError("analytic oracle mismatch")
            oracle["analytic_snapshot_sha256"] = expected.hexdigest()
        return {"status": "passed", "schema_version": 2, "input_records": rows, "live_entities": entities,
                "input_bytes": source.stat().st_size, "input_sha256": manifest["input_sha256"],
                "expected_snapshot_sha256": oracle["snapshot_sha256"], "observed_snapshot_sha256": actual,
                "output_bytes": snapshot.stat().st_size, "sqlite_oracle": oracle,
                "workload": {"pattern": "descending upserts", "hot_percent": hot_percent,
                             "payload_tag_bytes": 64, "run_mib": run_mib},
                **report, "fixture_seconds": generated - started,
                "generation_through_verification_seconds": time.perf_counter() - started,
                "memory_scope": "compiler process RSS including interpreter, excluding generator and SQLite",
                "spill_scope": "logical bytes for initial and merged runs, excluding published files and SQLite",
                "environment": {"python": sys.version, "os": platform.platform(),
                                "logical_cpus": os.cpu_count(), "sqlite": sqlite3.sqlite_version},
                "source_sha256": {p: digest_file(PROJECT / p) for p in (
                    "proof/stress.py", "proof/stress_child.py", "replayforge/core.py", "replayforge/__init__.py")},
                "claim": "single stress observation, filesystem caches retained"}


def save(path: Path, report: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        json.dump(report, stream, indent=2)
        stream.write("\n")
    try:
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--entities", type=int, default=10_000)
    parser.add_argument("--run-mib", type=int, default=8, help="Maximum encoded MiB per initial run")
    parser.add_argument("--hot-percent", type=int, default=0, help="0 for uniform, 1..99 for hot-key share")
    parser.add_argument("--output", type=Path, default=Path("results/local/stress100x.json"))
    args = parser.parse_args()
    try:
        validate(args.rows, args.entities, args.run_mib, args.hot_percent)
    except ValueError as exc:
        parser.error(str(exc))
    save(args.output, {"status": "running"})
    try:
        report = measure(args.rows, args.entities, args.run_mib, args.hot_percent)
    except Exception as exc:
        save(args.output, {"status": "failed", "error": str(exc)})
        raise
    save(args.output, report)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
