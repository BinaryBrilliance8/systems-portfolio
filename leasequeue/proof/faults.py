"""Kill real child processes at transaction boundaries and verify recovery.

This checks process-crash recovery. It does not simulate power loss, filesystem
corruption, or an external handler's side effects.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile

from leasequeue import Queue


POINTS = (
    "before_enqueue_commit",
    "after_enqueue_commit",
    "after_claim_commit",
    "before_complete_commit",
    "after_complete_commit",
    "after_recover_commit",
)

_CHILD = r'''
import sys
from leasequeue import Queue
path, point = sys.argv[1:]
with Queue(path) as queue:
    if point in ("before_enqueue_commit", "after_enqueue_commit"):
        queue.enqueue("job", {"input": 7})
    elif point == "after_claim_commit":
        queue.claim()
    elif point in ("before_complete_commit", "after_complete_commit"):
        lease = queue.claim()
        assert lease is not None
        queue.complete(lease, {"output": 14})
raise AssertionError("fault hook did not terminate the process: " + point)
'''


def _environment() -> dict[str, str]:
    env = os.environ.copy()
    root = str(Path(__file__).resolve().parents[1])
    env["PYTHONPATH"] = root + os.pathsep + env.get("PYTHONPATH", "")
    return env


def exercise(point: str, directory: Path) -> dict:
    if not __debug__:
        raise RuntimeError("fault verification requires assertions; run without -O or PYTHONOPTIMIZE")
    if point not in POINTS:
        raise ValueError("unknown fault point")
    path = directory / (point + ".sqlite3")
    if point not in ("before_enqueue_commit", "after_enqueue_commit"):
        with Queue(path) as queue:
            assert queue.enqueue("job", {"input": 7})
            if point == "after_recover_commit":
                assert queue.claim() is not None
    env = _environment()
    env["LEASEQUEUE_FAULT"] = point
    child = subprocess.run(
        [sys.executable, "-c", _CHILD, str(path), point],
        env=env, text=True, capture_output=True, timeout=20,
    )
    expected_exit = -signal.SIGKILL
    if child.returncode != expected_exit:
        raise AssertionError(
            f"{point}: expected SIGKILL ({expected_exit}), got "
            f"{child.returncode}; stderr={child.stderr!r} stdout={child.stdout!r}"
        )
    with Queue(path) as queue:
        rows = queue.snapshot()
        if point == "before_enqueue_commit":
            assert rows == [], rows
            assert queue.result("job") is None
            outcome = "enqueue rolled back; no accepted row"
        elif point == "after_complete_commit":
            assert len(rows) == 1 and rows[0]["status"] == "done", rows
            assert queue.result("job") == {"output": 14}
            assert queue.claim() is None
            outcome = "completion and result survived atomically"
        else:
            assert len(rows) == 1 and rows[0]["status"] == "ready", rows
            assert queue.result("job") is None
            expected_attempts = 0 if point == "after_enqueue_commit" else 1
            assert rows[0]["attempts"] == expected_attempts, rows
            lease = queue.claim()
            assert lease is not None
            assert queue.complete(lease, {"output": 14})
            assert queue.result("job") == {"output": 14}
            outcome = "committed job recovered; one final result committed"
        final = queue.stats()
    return {
        "point": point, "child_exit": child.returncode,
        "passed": True, "observation": outcome, "final_stats": final,
    }


def run_fault_suite() -> dict:
    if not __debug__:
        raise RuntimeError("proof refuses Python -O; correctness assertions must execute")
    with tempfile.TemporaryDirectory(prefix="leasequeue-faults-") as directory:
        observations = [exercise(point, Path(directory)) for point in POINTS]
    return {
        "schema_version": 1,
        "failure_model": "SIGKILL of a single coordinator process; not power loss",
        "cases": observations,
        "passed": len(observations),
    }


def main() -> int:
    if not __debug__:
        raise SystemExit("proof refuses Python -O; correctness assertions must execute")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = run_fault_suite()
    encoded = json.dumps(report, indent=2, sort_keys=True)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded + "\n", encoding="utf-8")
    print(encoded)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
