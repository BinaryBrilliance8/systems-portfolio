"""Measure durable batch acknowledgments on local TCP, then check every persisted result."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.client import HTTPConnection
import json
import math
import os
from pathlib import Path
import platform
import sqlite3
import statistics
import tempfile
import threading
import time

from leasequeue.batch import MAX_BATCH
from .service import ROOT, TOKEN, Server

HEADERS = {"Authorization": "Bearer " + TOKEN, "Content-Type": "application/json"}
# Strings with fixed width keep the canonical payload at exactly 1,024 bytes.
PAD = "x" * (1024 - len(b'{"blob":"","record":"00000000"}'))


def payload(index: int) -> dict:
    return {"blob": PAD, "record": f"{index:08d}"}


def batch_body(first: int, count: int) -> bytes:
    rows = [{"id": f"load-{i:08d}", "payload": payload(i)} for i in range(first, first + count)]
    return json.dumps({"jobs": rows}, separators=(",", ":")).encode("utf-8")


def check_database(path: Path, jobs: int) -> int:
    """Check actual data in a new read-only connection after the service releases ownership."""
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise RuntimeError("SQLite integrity check failed")
        count = 0
        for job_id, body, status, result in db.execute(
            "SELECT job_id,payload,status,result FROM jobs ORDER BY job_id"
        ):
            # Independent formula for the built-in checksum job. Do not call execute_job().
            expected = '{"blob":"' + PAD + '","record":"' + f"{count:08d}" + '"}'
            digest = hashlib.sha256(expected.encode()).hexdigest()
            if (job_id != f"load-{count:08d}" or body != expected or status != "done"
                    or not result or json.loads(result) != {"bytes": 1024, "fields": 2, "sha256": digest}):
                raise RuntimeError(f"incorrect persisted job at sorted position {count}")
            count += 1
        if count != jobs:
            raise RuntimeError(f"expected {jobs} retained jobs, found {count}")
        return count
    finally:
        db.close()


def percentiles(values_ns: list[int]) -> dict:
    ordered = sorted(values_ns)
    if not ordered or ordered[0] <= 0:
        raise ValueError("latency samples must be positive")
    return {f"p{p}_ms": ordered[math.ceil(len(ordered) * p / 100) - 1] / 1e6
            for p in (50, 95, 99)}


def submit_lane(port: int, gate: threading.Barrier, lane: int, jobs: int,
                batch: int, clients: int) -> list[list[int]]:
    """One persistent HTTP/1.1 connection per lane, one outstanding request per connection."""
    connection = HTTPConnection("127.0.0.1", port, timeout=15)
    timings = []
    try:
        connection.request("GET", "/v1/stats", headers=HEADERS)
        initial = connection.getresponse()
        if initial.status != 200 or json.loads(initial.read())["total"] != 0:
            raise RuntimeError("server was not empty before the trial")
        gate.wait(timeout=20)
        for first in range(lane * batch, jobs, batch * clients):
            started = time.perf_counter_ns()
            count = min(batch, jobs - first)
            body = batch_body(first, count)
            connection.request("POST", "/v1/batches", body=body, headers=HEADERS)
            response = connection.getresponse()
            receipt = json.loads(response.read())
            if response.status != 202 or receipt != {"submitted": count, "inserted": count}:
                raise RuntimeError(f"unexpected admission at {first}: HTTP {response.status} {receipt}")
            ack = time.perf_counter_ns()
            timings.append([first, count, started, ack - started])
        return timings
    except BaseException:
        gate.abort()
        raise
    finally:
        connection.close()


def trial(directory: Path, jobs: int, batch: int, clients: int, workers: int,
          drain_timeout: float) -> dict:
    # Hold row and pending capacities constant. Otherwise larger preformed batches
    # race the workers to the default 10k pending limit and bias successful samples.
    with Server(directory, workers=workers, total=jobs, pending=jobs) as server:
        gate = threading.Barrier(clients)
        with ThreadPoolExecutor(max_workers=clients) as pool:
            futures = [pool.submit(submit_lane, server.metadata["port"], gate, lane,
                                   jobs, batch, clients) for lane in range(clients)]
            samples = [sample for future in futures for sample in future.result()]
        samples.sort()
        if (len(samples) != math.ceil(jobs / batch)
                or any(first != i * batch or count != min(batch, jobs - first)
                       for i, (first, count, _, _) in enumerate(samples))):
            raise RuntimeError("missing, repeated or incorrectly sized batch")
        start = min(row[2] for row in samples)
        last_ack = max(row[2] + row[3] for row in samples)
        elapsed = (last_ack - start) / 1e9
        deadline = time.monotonic() + drain_timeout
        while True:
            stats = server.client.stats()
            if stats["total"] != jobs or stats["dead"]:
                raise RuntimeError(f"admission count mismatch or dead jobs: {stats}")
            if stats["done"] == jobs:
                completed = time.perf_counter_ns()
                break
            if time.monotonic() >= deadline:
                raise TimeoutError(f"drain deadline exceeded: {stats}")
            time.sleep(.1)
    checked = check_database(directory / "queue.sqlite", jobs)
    for row in samples:
        row[2] -= start
    through_completion = (completed - start) / 1e9
    return {
        "batch": batch, "requests": len(samples), "jobs": jobs,
        "admission_seconds": elapsed, "acknowledged_jobs_per_second": jobs / elapsed,
        "acknowledged_requests_per_second": len(samples) / elapsed,
        "ack": percentiles([row[3] for row in samples]),
        "through_observed_completion_seconds": through_completion,
        "completed_jobs_per_second": jobs / through_completion,
        "final_stats": stats, "retained_results_verified": checked, "samples": samples,
    }


def environment() -> dict:
    try:
        memory = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    except (ValueError, OSError):
        memory = None
    sources = sorted((ROOT / "leasequeue").glob("*.py")) + [Path(__file__), ROOT / "proof/service.py"]
    return {
        "os": platform.platform(), "architecture": platform.machine(), "cpus": os.cpu_count(),
        "physical_ram_bytes": memory, "python": platform.python_version(), "sqlite": sqlite3.sqlite_version,
        "source_sha256": {str(p.resolve().relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
                          for p in sources},
    }


def parse_batches(raw: str) -> list[int]:
    try:
        values = [int(part) for part in raw.split(",")]
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected comma-separated integer batch sizes") from exc
    if (not 1 <= len(values) <= 8 or len(set(values)) != len(values)
            or any(not 1 <= v <= MAX_BATCH for v in values)):
        raise argparse.ArgumentTypeError(f"provide 1..8 distinct batch sizes in 1..{MAX_BATCH}")
    return values


def save(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        name = Path(stream.name)
        try:
            json.dump(data, stream, allow_nan=False, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.replace(name, path)
        finally:
            name.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=20000, help="jobs per batch size per repeat")
    parser.add_argument("--batches", type=parse_batches, default="1,8,32")
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--drain-timeout", type=float, default=600)
    parser.add_argument("--output", type=Path, default=Path("results/local/tcp.json"))
    args = parser.parse_args()
    if not (1 <= args.jobs <= 50000 and 1 <= args.clients <= 16 and 1 <= args.workers <= 16
            and 1 <= args.repeats <= 5 and 0 < args.drain_timeout <= 3600):
        parser.error("jobs 1..50000, clients/workers 1..16, repeats 1..5, drain timeout (0,3600]")
    if args.jobs < max(args.batches) * args.clients:
        parser.error("provide at least one full batch per client for the largest size")
    trials = []
    report = {
        "status": "running", "environment": environment(), "trials": trials,
        "workload": {"jobs_per_trial": args.jobs, "clients": args.clients, "workers": args.workers,
                     "repeats": args.repeats, "batches": args.batches, "payload_bytes_per_job": 1024,
                     "transport": "HTTP/1.1 over loopback TCP, persistent authenticated connections",
                     "model": "closed-loop preformed batches, concurrent worker execution, no retries",
                     "scope": "payload construction through validated post-commit receipt, excludes batch fill",
                     "latency": "nearest-rank per request, perf_counter_ns",
                     "storage": "SQLite DELETE, synchronous EXTRA", "drain_poll_seconds": .1},
        "sample_columns": ["first_job_index", "batch_count", "start_offset_ns", "ack_duration_ns"],
    }
    save(args.output, report)
    try:
        for repeat in range(args.repeats):
            for batch in args.batches[::1 if repeat % 2 == 0 else -1]:
                print(f"Trial {repeat+1}, batch {batch}, {args.jobs} jobs", flush=True)
                with tempfile.TemporaryDirectory(prefix="leasequeue-tcp-") as temp:
                    result = trial(Path(temp), args.jobs, batch, args.clients, args.workers, args.drain_timeout)
                result["repeat"] = repeat + 1
                trials.append(result)
                save(args.output, report)
                print(json.dumps({key: value for key, value in result.items() if key != "samples"}), flush=True)
    except BaseException as exc:
        report.update(status="failed", error_type=type(exc).__name__)
        save(args.output, report)
        raise
    report["medians"] = {}
    for batch in args.batches:
        rows = [row for row in trials if row["batch"] == batch]
        report["medians"][str(batch)] = {
            "acknowledged_jobs_per_second": statistics.median(row["acknowledged_jobs_per_second"] for row in rows),
            "completed_jobs_per_second": statistics.median(row["completed_jobs_per_second"] for row in rows),
            "ack": {key: statistics.median(row["ack"][key] for row in rows) for key in rows[0]["ack"]},
        }
    report["status"] = "passed"
    save(args.output, report)
    print(json.dumps(report["medians"], indent=2))


if __name__ == "__main__":
    main()
