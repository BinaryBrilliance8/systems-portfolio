"""Time only the compiler. Fixture generation and SQLite run in the parent."""
import json
from pathlib import Path
import resource
import sys
import time

from replayforge import compile_snapshot


def run(root: Path, run_bytes: int) -> dict:
    started = time.perf_counter()
    result = compile_snapshot(root / "input.jsonl", root / "out", chunk_records=100_000,
                              run_bytes=run_bytes, fan_in=8, disk_budget_bytes=512 * 1024**2)
    elapsed = time.perf_counter() - started
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {"elapsed_seconds": elapsed, "run": result["run"],
            "peak_process_rss_bytes": int(rss if sys.platform == "darwin" else 1024 * rss)}


if __name__ == "__main__":
    print(json.dumps(run(Path(sys.argv[1]), int(sys.argv[2]))))
