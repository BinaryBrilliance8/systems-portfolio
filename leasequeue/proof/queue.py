"""Compare enqueue commit batches fairly; this is NOT end-to-end queue latency.

Each measured trial is a fresh subprocess and database. Fixture creation and
queue initialization are outside the timer. All variants use the same durable
DELETE journal configuration and enqueue_many API; batch size alone differs.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import resource
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time

from leasequeue import Queue


def _validate(args: argparse.Namespace) -> None:
    if not __debug__:
        raise ValueError("benchmark verification requires assertions; run without -O or PYTHONOPTIMIZE")
    if not 1 <= args.jobs <= 100_000:
        raise ValueError("jobs must be between 1 and 100000")
    if not 11 <= args.payload_bytes <= 65_536:
        raise ValueError("payload-bytes must be between 11 and 65536")
    if args.jobs * args.payload_bytes > 64 * 1024 * 1024:
        raise ValueError("workload exceeds the 64 MiB encoded input budget")
    if not 1 <= args.repeats <= 20:
        raise ValueError("repeats must be between 1 and 20")


def _manifest() -> dict:
    root = Path(__file__).resolve().parents[1]
    digest = hashlib.sha256()
    files = []
    for directory in ("leasequeue", "proof", "tests"):
        files.extend((root / directory).rglob("*.py"))
    for path in sorted(files):
        digest.update(str(path.relative_to(root)).encode() + b"\0")
        digest.update(path.read_bytes() + b"\0")
    commit = None
    try:
        git_root = subprocess.check_output(
            ["git", "rev-parse", "--show-toplevel"], cwd=root,
            stderr=subprocess.DEVNULL, text=True,
        ).strip()
        if Path(git_root).resolve() == root:
            commit = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=root,
                stderr=subprocess.DEVNULL, text=True,
            ).strip()
    except (OSError, subprocess.CalledProcessError):
        pass
    return {
        "python": sys.version, "sqlite": sqlite3.sqlite_version,
        "os": platform.platform(), "machine": platform.machine(),
        "processor": platform.processor() or "not reported",
        "logical_cpu_count": os.cpu_count(), "source_sha256": digest.hexdigest(),
        "git_commit": commit, "temporary_storage_parent": tempfile.gettempdir(),
        "timing_clock": "time.perf_counter_ns",
        "memory_scope": "ru_maxrss peak for one benchmark subprocess; includes imports/fixtures",
        "filesystem_cache": "not dropped; fresh database is not a cold filesystem-cache claim",
        "durability_contract": "journal_mode=DELETE, synchronous=EXTRA",
    }


def _measure(args: argparse.Namespace) -> dict:
    rng = random.Random(args.seed)
    payload = {"blob": "".join(rng.choices("abcdefghijklmnopqrstuvwxyz0123456789", k=args.payload_bytes - 11))}
    encoded = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    assert len(encoded) == args.payload_bytes
    jobs = [(f"job-{index:08d}", payload) for index in range(args.jobs)]
    latencies = []
    with tempfile.TemporaryDirectory(prefix="leasequeue-benchmark-") as directory:
        path = Path(directory) / "queue.sqlite3"
        with Queue(path, max_pending=args.jobs, max_total_jobs=args.jobs) as queue:
            configuration = queue.configuration() if hasattr(queue, "configuration") else {
                "journal_mode": "DELETE", "synchronous": "EXTRA (constructor contract)"
            }
            inserted = 0
            start = time.perf_counter_ns()
            for offset in range(0, args.jobs, args.batch):
                batch = jobs[offset:offset + args.batch]
                before = time.perf_counter_ns()
                count = queue.enqueue_many(batch)
                after = time.perf_counter_ns()
                latencies.append(after - before)
                inserted += count
            elapsed = time.perf_counter_ns() - start
            assert inserted == args.jobs
            stats = queue.stats()
            assert stats["total"] == args.jobs and stats["ready"] == args.jobs, stats
        with Queue(path, max_pending=args.jobs, max_total_jobs=args.jobs) as reopened:
            assert reopened.stats()["ready"] == args.jobs
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        rss_bytes = int(rss if sys.platform == "darwin" else rss * 1024)
    return {
        "batch_size": args.batch, "jobs": args.jobs,
        "payload_json_bytes": args.payload_bytes,
        "payload_sha256": hashlib.sha256(encoded).hexdigest(),
        "commits": len(latencies), "elapsed_ns": elapsed,
        "enqueue_jobs_per_second": args.jobs / (elapsed / 1_000_000_000),
        "commit_batch_latency_ns": {
            "median": statistics.median(latencies), "max": max(latencies),
            "raw": latencies,
        },
        "peak_process_rss_bytes": rss_bytes,
        "configuration": configuration,
        "verified_ready_rows_after_reopen": args.jobs,
    }


def run_benchmark(args: argparse.Namespace) -> dict:
    if not __debug__:
        raise RuntimeError("proof refuses Python -O; correctness assertions must execute")
    _validate(args)
    trials = []
    for repetition in range(args.repeats):
        order = (1, 32) if repetition % 2 == 0 else (32, 1)
        for batch in order:
            child = subprocess.run(
                [sys.executable, "-m", "proof.queue", "--child", "--batch", str(batch),
                 "--jobs", str(args.jobs), "--payload-bytes", str(args.payload_bytes),
                 "--seed", str(args.seed), "--repeats", "1"],
                cwd=Path(__file__).resolve().parents[1],
                capture_output=True, text=True, timeout=600,
            )
            if child.returncode:
                raise RuntimeError(f"benchmark child failed: {child.stderr}\n{child.stdout}")
            row = json.loads(child.stdout)
            row["repetition"] = repetition
            row["position_in_pair"] = len(trials) % 2
            trials.append(row)
    summaries = {}
    for batch in (1, 32):
        selected = [r for r in trials if r["batch_size"] == batch]
        rates = [r["enqueue_jobs_per_second"] for r in selected]
        summaries[str(batch)] = {
            "enqueue_jobs_per_second_median": statistics.median(rates),
            "enqueue_jobs_per_second_min": min(rates),
            "enqueue_jobs_per_second_max": max(rates),
            "peak_process_rss_bytes_max": max(r["peak_process_rss_bytes"] for r in selected),
            "commits_per_trial": math.ceil(args.jobs / batch),
        }
    paired = []
    for repetition in range(args.repeats):
        pair = {r["batch_size"]: r for r in trials if r["repetition"] == repetition}
        paired.append(pair[32]["enqueue_jobs_per_second"] / pair[1]["enqueue_jobs_per_second"])
    return {
        "schema_version": 1,
        "metric_scope": "enqueue ingestion and commit batch latency; no handlers, workers, or end-to-end job latency; batching amortizes all API/transaction overhead, not an isolated fsync experiment",
        "manifest": _manifest(),
        "workload": {"jobs": args.jobs, "payload_json_bytes": args.payload_bytes, "seed": args.seed, "repeats": args.repeats},
        "summary_by_batch": summaries,
        "paired_throughput_ratios_batch32_over_batch1": paired,
        "paired_throughput_ratio_median": statistics.median(paired),
        "raw_trials": trials,
    }


def main() -> int:
    if not __debug__:
        raise SystemExit("proof refuses Python -O; correctness assertions must execute")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=1000)
    parser.add_argument("--payload-bytes", type=int, default=1024)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--batch", type=int, choices=(1, 32), default=1, help=argparse.SUPPRESS)
    args = parser.parse_args()
    try:
        _validate(args)
    except ValueError as exc:
        parser.error(str(exc))
    report = _measure(args) if args.child else run_benchmark(args)
    encoded = json.dumps(report, indent=2, sort_keys=True)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded + "\n", encoding="utf-8")
    if args.child or not args.output:
        print(encoded)
    else:
        print(json.dumps({"output": str(args.output), "workload": report["workload"],
                          "summary_by_batch": report["summary_by_batch"],
                          "paired_throughput_ratio_median": report["paired_throughput_ratio_median"]}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
