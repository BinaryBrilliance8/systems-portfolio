"""Streaming high-cardinality admission check, distinct from the paired benchmark."""
import argparse
import json
from pathlib import Path
import resource
import shutil
import sys
import tempfile
import time

from leasequeue import CapacityExceeded, Queue


def main():
    if not __debug__:
        raise SystemExit("proof refuses Python -O; correctness assertions must execute")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=100000)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not 1 <= args.jobs <= 100000:
        parser.error("jobs must be 1..100000")
    # Conservative headroom estimate, not a hard total-filesystem quota.
    required_free = args.jobs * 1536 * 3
    if shutil.disk_usage(tempfile.gettempdir()).free < required_free:
        parser.error(f"insufficient temporary-disk headroom; require {required_free} bytes")
    payload = {"blob": "x" * 1013}  # 1024 canonical UTF-8 JSON bytes
    with tempfile.TemporaryDirectory(prefix="leasequeue-stress-") as directory:
        path = Path(directory) / "q.sqlite"
        with Queue(path, max_pending=args.jobs, max_total_jobs=args.jobs) as queue:
            start = time.perf_counter()
            for offset in range(0, args.jobs, 256):
                items = [(f"stress-{i}", payload) for i in range(offset, min(offset + 256, args.jobs))]
                assert queue.enqueue_many(items) == len(items)
            elapsed = time.perf_counter() - start
            assert queue.stats()["total"] == args.jobs
            assert queue.stats()["ready"] == args.jobs
            rejected = False
            try:
                queue.enqueue("overflow", {})
            except CapacityExceeded:
                rejected = True
            assert rejected
            count, after = 0, 0
            while page := queue.snapshot(after_seq=after):
                assert len(page) <= 1000
                assert page[0]["seq"] > after
                count += len(page)
                after = page[-1]["seq"]
            assert count == args.jobs
        database_bytes = path.stat().st_size
        with Queue(path, max_pending=args.jobs, max_total_jobs=args.jobs) as reopened:
            assert reopened.stats()["ready"] == args.jobs
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        report = {"status": "passed", "jobs": args.jobs, "payload_json_bytes": 1024,
                  "batch_size": 256, "enqueue_seconds": elapsed,
                  "retained_rows_after_reopen": args.jobs, "overflow_rejected": rejected,
                  "paged_rows": count, "maximum_snapshot_rows": 1000,
                  "final_database_bytes": database_bytes,
                  "peak_process_rss_bytes": int(rss if sys.platform == "darwin" else rss * 1024),
                  "scope": "single-process streaming admission, no worker execution; RSS includes imports",
                  "disk_scope": "final SQLite size, not temporary-journal high-water usage"}
    encoded = json.dumps(report, indent=2, sort_keys=True)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded + "\n")
    print(encoded)


if __name__ == "__main__":
    main()
