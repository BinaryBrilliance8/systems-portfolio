"""Run a real local queue lifecycle; this is not the ingestion microbenchmark."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import tempfile
import sys

from . import Queue
from .runner import process_pending


def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "serve":
        from .service import main as serve
        return serve(sys.argv[2:])
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve", help="run the HTTP API and persistent background workers")
    demo = commands.add_parser("demo", help="enqueue deterministic jobs and execute in spawned workers")
    demo.add_argument("--jobs", type=int, default=200)
    demo.add_argument("--workers", type=int, default=4)
    demo.add_argument("--db", type=Path, help="optional persistent database; default is a temporary demo")
    args = parser.parse_args()
    if not 1 <= args.jobs <= 10000:
        parser.error("--jobs must be in [1, 10000]")
    if not 1 <= args.workers <= 16:
        parser.error("--workers must be in [1, 16]")
    with tempfile.TemporaryDirectory(prefix="leasequeue-demo-") as temporary:
        database = args.db if args.db else Path(temporary) / "queue.sqlite"
        database.parent.mkdir(parents=True, exist_ok=True)
        with Queue(database) as queue:
            inserted = 0
            for start in range(0, args.jobs, 32):
                inserted += queue.enqueue_many([
                    (f"demo-{i}", {"record_id": i, "value": f"record-{i}", "valid": True})
                    for i in range(start, min(start + 32, args.jobs))
                ])
            report = process_pending(queue, workers=args.workers)
            report["inserted"] = inserted
            report["persistence"] = str(database) if args.db else "temporary (removed after command)"
            report["result_sample"] = queue.result("demo-0")
            print(json.dumps(report, indent=2, sort_keys=True))
            if report["stats"]["dead"]:
                raise SystemExit(1)


if __name__ == "__main__":
    main()
