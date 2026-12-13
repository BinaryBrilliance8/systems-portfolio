"""Bounded local worker runner. Only the parent process accesses SQLite."""
from __future__ import annotations

import multiprocessing as mp
from multiprocessing.connection import wait
import math
import json
import time
from dataclasses import dataclass
from typing import Any

from .worker import validate_job
from .core import canonical_json


def _worker(connection: Any, handler: Any, result_limit: int) -> None:
    try:
        while True:
            payload = connection.recv()
            if payload is None:
                return
            try:
                result = handler(payload)
                encoded = canonical_json(result, result_limit)
                connection.send({"ok": True, "result": json.loads(encoded)})
            except Exception as exc:
                connection.send({"ok": False, "error": f"{type(exc).__name__}: {exc}"[:4096]})
    except (EOFError, BrokenPipeError):
        return
    finally:
        connection.close()


@dataclass
class Slot:
    process: Any
    connection: Any
    lease: Any = None
    started: float = 0.0


def _start(context: Any, handler: Any, result_limit: int) -> Slot:
    parent, child = context.Pipe(duplex=True)
    process = context.Process(target=_worker, args=(child, handler, result_limit), daemon=True)
    try:
        process.start()
    except BaseException:
        parent.close()
        child.close()
        raise
    child.close()
    return Slot(process, parent)


def _stop(slot: Slot) -> None:
    slot.connection.close()
    if slot.process.is_alive():
        slot.process.terminate()
    slot.process.join(timeout=2)
    if slot.process.is_alive():
        slot.process.kill()
        slot.process.join(timeout=2)
    slot.process.close()


def process_pending(queue: Any, *, workers: int = 4, job_timeout: float = 10,
                    run_timeout: float = 120, handler: Any = validate_job) -> dict[str, Any]:
    """Run a trusted, spawn-picklable handler with bounded concurrency.

    Worker death and deadlines are explicit failures. The queue owns retry policy.
    Timeouts bound handler execution, not a security sandbox or OS memory usage.
    """
    if isinstance(workers, bool) or not isinstance(workers, int) or not 1 <= workers <= 16:
        raise ValueError("workers must be an integer in [1, 16]")
    for value in (job_timeout, run_timeout):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
            raise ValueError("timeouts must be positive finite numbers")
    context = mp.get_context("spawn")
    result_limit = queue.configuration()["max_payload_bytes"]
    slots: list[Slot] = []
    counts = {"completed_this_run": 0, "failed_attempts": 0, "stale_results": 0,
              "worker_restarts": 0}
    started = time.perf_counter()
    try:
        for _ in range(workers):
            slots.append(_start(context, handler, result_limit))
        while True:
            if time.perf_counter() - started > run_timeout:
                raise TimeoutError("run deadline reached; unfinished jobs remain recoverable on reopen")
            queue.reclaim_expired()
            for i, slot in enumerate(slots):
                # Deadline includes dispatch, startup, IPC, and observing the result.
                expired = slot.lease is not None and time.monotonic() - slot.started >= job_timeout
                if expired:
                    queue.fail(slot.lease, "handler deadline")
                    counts["failed_attempts"] += 1
                    _stop(slot)
                    slots[i] = _start(context, handler, result_limit)
                    counts["worker_restarts"] += 1
                    slot = slots[i]
                if slot.lease is not None and slot.connection.poll():
                    try:
                        response = slot.connection.recv()
                    except (EOFError, OSError):
                        response = {"ok": False, "error": "worker disconnected"}
                    if time.monotonic() - slot.started >= job_timeout:
                        response = {"ok": False, "error": "handler deadline"}
                    if response.get("ok"):
                        accepted = queue.complete(slot.lease, response["result"])
                        counts["completed_this_run" if accepted else "stale_results"] += 1
                    else:
                        queue.fail(slot.lease, response.get("error", "worker failed"))
                        counts["failed_attempts"] += 1
                    slot.lease = None
                if not slot.process.is_alive():
                    if slot.lease is not None:
                        queue.fail(slot.lease, "worker died")
                        counts["failed_attempts"] += 1
                    _stop(slot)
                    slots[i] = _start(context, handler, result_limit)
                    counts["worker_restarts"] += 1
                    slot = slots[i]
                if slot.lease is None:
                    lease = queue.claim()
                    if lease is not None:
                        try:
                            slot.connection.send(lease.payload)
                        except (BrokenPipeError, EOFError, OSError):
                            queue.fail(lease, "dispatch failed")
                            counts["failed_attempts"] += 1
                            _stop(slot)
                            slots[i] = _start(context, handler, result_limit)
                            counts["worker_restarts"] += 1
                        else:
                            slot.lease = lease
                            slot.started = time.monotonic()
            stats = queue.stats()
            if stats["ready"] == 0 and stats["leased"] == 0 and all(s.lease is None for s in slots):
                return {**counts, "elapsed_seconds": time.perf_counter() - started,
                        "workers": workers, "stats": stats}
            active = [s.connection for s in slots if s.lease is not None]
            if active:
                wait(active, timeout=0.01)
            else:
                time.sleep(0.001)
    finally:
        for slot in slots:
            try:
                _stop(slot)
            except (ValueError, OSError):
                pass
