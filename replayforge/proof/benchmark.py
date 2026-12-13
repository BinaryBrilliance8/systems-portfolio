"""Paired whole-pipeline measurements: one large run versus bounded small runs."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import resource
import statistics
import subprocess
import sys
import tempfile
import time

from replayforge import compile_snapshot


def fixture(path, rows, seed):
    rng = random.Random(seed)
    events = []
    for index in range(rows):
        if index and index % 10 == 0:
            value = json.loads(json.dumps(events[rng.randrange(len(events))]))
        elif index and index % 37 == 0:
            value = json.loads(json.dumps(events[rng.randrange(len(events))]))
            value["op"] = "upsert"
            value["payload"] = {"conflict": index}
        else:
            value = {"entity_id": f"entity-{rng.randrange(max(1,rows//10)):07d}",
                     "version": rng.randrange(30), "event_id": f"event-{index:09d}",
                     "op": "delete" if index % 13 == 0 else "upsert"}
            if value["op"] == "upsert":
                value["payload"] = {"value": rng.randrange(1000), "category": index % 7, "text": "x" * 40}
        events.append(value)
    rng.shuffle(events)
    path.write_text("".join(json.dumps(item, sort_keys=True, separators=(",", ":")) + "\n" for item in events))
    # Independent, deliberately in-memory correctness oracle, outside timed children.
    groups = {}
    for row in events:
        key = row["entity_id"], row["version"], row["event_id"]
        variant = json.dumps([row["op"], row.get("payload", {})], sort_keys=True)
        groups.setdefault(key, {})[variant] = row
    winners = {}
    for key, variants in groups.items():
        if len(variants) != 1:
            continue
        if key[0] not in winners or key[1:] > winners[key[0]][0]:
            winners[key[0]] = key[1:], next(iter(variants.values()))
    lines = []
    for entity, (_, row) in sorted(winners.items()):
        if row["op"] == "upsert":
            lines.append(json.dumps({"entity_id": entity, "version": row["version"],
                         "event_id": row["event_id"], "payload": row["payload"]},
                         sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n")
    return hashlib.sha256("".join(lines).encode()).hexdigest()


def child(args):
    with tempfile.TemporaryDirectory(prefix="replayforge-measure-") as temporary:
        started = time.perf_counter()
        report = compile_snapshot(args.input, temporary, chunk_records=args.chunk_records,
                                  run_bytes=64*1024*1024 if args.chunk_records == args.rows else 1024*1024,
                                  fan_in=16)
        elapsed = time.perf_counter() - started
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        if report["snapshot_sha256"] != args.expected:
            raise RuntimeError("candidate output disagrees with independent oracle")
        return {"chunk_records": args.chunk_records, "elapsed_seconds": elapsed,
                "rows_per_second": args.rows / elapsed,
                "peak_process_rss_bytes": int(rss if sys.platform == "darwin" else rss*1024),
                "snapshot_sha256": report["snapshot_sha256"], "counts": report["counts"],
                "run": report["run"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=10000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--input", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--expected", help=argparse.SUPPRESS)
    parser.add_argument("--chunk-records", type=int, default=256, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not 512 <= args.rows <= 100000 or not 1 <= args.repeats <= 10:
        parser.error("rows must be 512..100000 and repeats 1..10")
    if args.child:
        print(json.dumps(child(args)))
        return
    root = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="replayforge-fixture-") as temporary:
        path = Path(temporary) / "input.jsonl"
        expected = fixture(path, args.rows, args.seed)
        input_sha = hashlib.sha256(path.read_bytes()).hexdigest()
        trials = []
        for repetition in range(args.repeats):
            for size in ((args.rows, 256) if repetition % 2 == 0 else (256, args.rows)):
                run = subprocess.run([sys.executable, "-m", "proof.benchmark", "--child", "--input", str(path),
                     "--expected", expected, "--rows", str(args.rows), "--chunk-records", str(size)],
                     cwd=root, capture_output=True, text=True, timeout=120)
                if run.returncode:
                    raise RuntimeError(run.stderr + run.stdout)
                row = json.loads(run.stdout)
                row.update(repetition=repetition, variant="single_run" if size==args.rows else "bounded_runs")
                trials.append(row)
    summaries = {}
    for variant in ("single_run", "bounded_runs"):
        selected = [row for row in trials if row["variant"] == variant]
        summaries[variant] = {"median_seconds": statistics.median(r["elapsed_seconds"] for r in selected),
            "min_seconds": min(r["elapsed_seconds"] for r in selected),
            "max_seconds": max(r["elapsed_seconds"] for r in selected),
            "maximum_peak_process_rss_bytes": max(r["peak_process_rss_bytes"] for r in selected)}
    hashes = {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
              for directory in ("replayforge", "proof", "tests") for p in sorted((root/directory).rglob("*.py"))}
    report = {"schema_version": 1, "workload": {"rows":args.rows,"repeats":args.repeats,"seed":args.seed,"input_sha256":input_sha},
        "summary": summaries, "trials": trials, "expected_snapshot_sha256": expected,
        "environment": {"python":sys.version,"os":platform.platform(),"architecture":platform.machine(),"logical_cpus":os.cpu_count()},
        "source_sha256": hashes,
        "scope":"whole local pipeline including publication; cold process, filesystem caches not dropped; RSS includes imports",
        "baseline":"same correct pipeline with one large in-memory run; bounded variant uses 256 records/run and multi-pass merge"}
    encoded = json.dumps(report, indent=2, sort_keys=True)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded+"\n")
        print(json.dumps({"output":str(args.output),"summary":summaries},indent=2))
    else:
        print(encoded)


if __name__ == "__main__":
    main()
