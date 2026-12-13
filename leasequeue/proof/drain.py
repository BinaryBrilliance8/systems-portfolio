"""Stop a busy TCP service. The worker stays paused until ASGI shutdown starts."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import signal
import sqlite3
import tempfile
import time

from .service import Server
from leasequeue.worker import validate_job


def check(directory: Path):
    payload = {"record": "before-shutdown"}
    with Server(directory, workers=1) as server:
        worker = server.metadata["worker_pids"][0]
        paused = False
        try:
            os.kill(worker, signal.SIGSTOP)
            paused = True
            reply = server.client.submit("drain", payload)
            deadline = time.monotonic() + 4
            while server.client.stats()["leased"] != 1:
                if time.monotonic() > deadline:
                    raise RuntimeError("expected a job blocked in the worker")
                time.sleep(.02)
            server.process.terminate()
            deadline = time.monotonic() + 4
            while '"event": "drain_started"' not in (directory / "server.log").read_text():
                if server.process.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("service did not start a graceful drain")
                time.sleep(.01)
            if (directory / "ready.json").exists():
                raise RuntimeError("readiness record retained during shutdown")
        finally:
            if paused:
                try:
                    os.kill(worker, signal.SIGCONT)
                except ProcessLookupError:
                    pass
        code = server.process.wait(timeout=15)
        if code not in (0, -signal.SIGTERM) or '"event": "drain_finished"' not in (directory / "server.log").read_text():
            raise RuntimeError(f"incomplete shutdown, exit {code}")
    # Avoid Queue startup: recovery could hide a failure to drain.
    with closing(sqlite3.connect((directory / "queue.sqlite").as_uri() + "?mode=ro", uri=True)) as db:
        status, attempts, data = db.execute("SELECT status,attempts,result FROM jobs WHERE job_id='drain'").fetchone()
    if (not reply["inserted"] or status != "done" or attempts != 1
            or json.loads(data) != validate_job(payload)):
        raise RuntimeError("accepted work did not finish during shutdown")
    return {"status": "passed", "signal": "SIGTERM", "service_exit": code,
            "completed_before_restart": True, "worker_resumed_after_shutdown_started": True,
            "attempts": attempts, "readiness_withdrawn": True}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("results/local/drain.json"))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="drain-") as root:
        result = check(Path(root).resolve())
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))
