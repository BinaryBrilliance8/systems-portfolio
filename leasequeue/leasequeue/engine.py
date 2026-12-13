"""Bounded command actor with one SQLite owner and a persistent spawned pool.

The HTTP event loop never accesses SQLite or waits on a worker pipe. A command's
Future represents its result, not its execution lifetime: canceling that Future
does not undo an admitted mutation. Clients retry uncertain submissions with the
same job ID. A mailbox admission is not a durable job acknowledgement.
"""
from __future__ import annotations

from concurrent.futures import Future, InvalidStateError
from dataclasses import dataclass
import json
import multiprocessing as mp
from pathlib import Path
import queue as channels
import sqlite3
import threading
import time
from typing import Any, Callable

from .batch import freeze_batch
from .core import Queue, _finite_number, _job_id, _positive_int, canonical_json
from .runner import Slot, _start, _stop
from .worker import execute_job


class Busy(RuntimeError):
    """The bounded actor is unavailable, full, or shutting down."""


@dataclass
class Command:
    operation: str
    args: tuple
    kwargs: dict
    future: Future


class Broker:
    """Persistent single-owner queue execution engine for one service process."""

    OPERATIONS = frozenset({"enqueue", "enqueue_many", "get", "list", "stats", "retry", "metrics"})

    def __init__(self, path: str | Path, *, workers: int = 2,
                 max_pending: int = 10000, max_total_jobs: int = 100000,
                 max_payload_bytes: int = 65536, max_attempts: int = 3,
                 lease_seconds: float = 30, job_timeout: float = 10,
                 mailbox_size: int = 128, handler: Callable = execute_job):
        self.path = Path(path)
        self.workers = _positive_int("workers", workers)
        if self.workers > 16:
            raise ValueError("workers cannot exceed 16")
        self.job_timeout = _finite_number("job_timeout", job_timeout)
        if self.job_timeout <= 0:
            raise ValueError("job_timeout must be positive")
        mailbox_size = _positive_int("mailbox_size", mailbox_size)
        if mailbox_size > 4096:
            raise ValueError("mailbox_size cannot exceed 4096")
        if not callable(handler):
            raise ValueError("handler must be callable and spawn-picklable")
        self._handler = handler
        self._options = dict(max_pending=max_pending, max_total_jobs=max_total_jobs,
                             max_payload_bytes=max_payload_bytes, max_attempts=max_attempts,
                             lease_seconds=lease_seconds)
        self._result_limit = _positive_int("max_payload_bytes", max_payload_bytes)
        self._mailbox: channels.Queue[Command] = channels.Queue(maxsize=mailbox_size)
        self._guard = threading.Lock()
        self._ready = threading.Event()
        self._wake = threading.Event()
        self._thread: threading.Thread | None = None
        self._accepting = False
        self._closing = False
        self._deadline = float("inf")
        self._fatal: BaseException | None = None
        self._pids: tuple[int, ...] = ()
        self._started_at = 0.0
        self._counters = {
            "commands_total": 0, "command_errors": 0, "completed_total": 0,
            "failed_attempts_total": 0, "stale_results_total": 0,
            "worker_restarts_total": 0, "expired_leases_total": 0,
        }

    @property
    def healthy(self) -> bool:
        with self._guard:
            return bool(self._accepting and self._fatal is None and self._thread
                        and self._thread.is_alive())

    @property
    def worker_pids(self) -> tuple[int, ...]:
        with self._guard:
            return self._pids

    def start(self) -> Broker:
        with self._guard:
            if self._thread is not None:
                raise RuntimeError("Broker instances can only be started once")
            self._thread = threading.Thread(target=self._run, name="leasequeue-owner", daemon=True)
            self._thread.start()
        if not self._ready.wait(timeout=15):
            self.close(grace=0)
            raise TimeoutError("queue owner did not initialize within 15 seconds")
        with self._guard:
            error = self._fatal
            ready = self._accepting
        if error is not None:
            raise RuntimeError(f"queue owner failed to initialize: {error}") from error
        if not ready:
            raise Busy("queue owner stopped during startup")
        return self

    def submit(self, operation: str, *args: Any, **kwargs: Any) -> Future:
        if operation not in self.OPERATIONS:
            raise ValueError("unsupported broker operation")
        # Freeze caller-owned mutable input before admission to the actor mailbox.
        if operation == "enqueue":
            if len(args) != 2 or kwargs:
                raise ValueError("enqueue requires job ID and payload")
            args = (_job_id(args[0]), json.loads(canonical_json(args[1], self._result_limit)))
        elif operation == "enqueue_many":
            if len(args) != 1 or kwargs:
                raise ValueError("enqueue_many requires one list of ID/payload pairs")
            args = (freeze_batch(args[0], self._result_limit),)
        future: Future = Future()
        command = Command(operation, args, dict(kwargs), future)
        with self._guard:
            if not self._accepting or self._fatal is not None:
                raise Busy("queue owner is unavailable or stopping")
            try:
                self._mailbox.put_nowait(command)
            except channels.Full as exc:
                raise Busy("command mailbox is full; retry with the same job ID") from exc
        self._wake.set()
        return future

    def close(self, grace: float = 5) -> None:
        grace = _finite_number("grace", grace)
        if grace < 0:
            raise ValueError("grace cannot be negative")
        with self._guard:
            self._accepting = False
            self._closing = True
            self._deadline = min(self._deadline, time.monotonic() + grace)
            thread = self._thread
        self._wake.set()
        if thread is None:
            return
        if thread is threading.current_thread():
            raise RuntimeError("owner thread cannot join itself")
        # SQLite's busy timeout is 5 s; worker cleanup has bounded joins.
        thread.join(timeout=grace + self.workers * 4 + 6)
        if thread.is_alive():
            raise TimeoutError("queue owner did not stop within the bounded shutdown interval")

    @staticmethod
    def _reply(command: Command, *, value: Any = None, error: BaseException | None = None) -> None:
        # Future cancellation is a client observation, never a transaction rollback.
        try:
            if error is None:
                command.future.set_result(value)
            else:
                command.future.set_exception(error)
        except InvalidStateError:
            pass

    def _execute(self, queue: Queue, command: Command, slots: list[Slot]) -> Any:
        op, args, kwargs = command.operation, command.args, command.kwargs
        if op == "enqueue":
            inserted = queue.enqueue(*args, **kwargs)
            return {"inserted": inserted, "job": queue.job(args[0])}
        if op == "enqueue_many":
            inserted = queue.enqueue_many(args[0])
            return {"submitted": len(args[0]), "inserted": inserted}
        if op == "get":
            return queue.job(*args, **kwargs)
        if op == "list":
            return queue.snapshot(*args, **kwargs)
        if op == "stats":
            return queue.stats()
        if op == "retry":
            return queue.retry_dead(*args, **kwargs)
        if op == "metrics":
            return {**self._counters, **queue.stats(), "mailbox_depth": self._mailbox.qsize(),
                    "workers_active": sum(s.lease is not None for s in slots),
                    "workers_configured": self.workers,
                    "uptime_seconds": time.monotonic() - self._started_at}
        raise ValueError("unsupported broker operation")

    def _replace(self, slots: list[Slot], index: int, context: Any) -> Slot:
        _stop(slots[index])
        replacement = _start(context, self._handler, self._result_limit)
        slots[index] = replacement
        self._counters["worker_restarts_total"] += 1
        with self._guard:
            self._pids = tuple(s.process.pid for s in slots)
        return replacement

    def _tick(self, queue: Queue, slots: list[Slot], context: Any, *, dispatch: bool) -> None:
        if any(slot.lease is not None for slot in slots):
            self._counters["expired_leases_total"] += queue.reclaim_expired()
        for index, slot in enumerate(slots):
            if slot.lease is not None and time.monotonic() - slot.started >= self.job_timeout:
                queue.fail(slot.lease, "handler deadline")
                self._counters["failed_attempts_total"] += 1
                slot = self._replace(slots, index, context)
            if slot.lease is not None and slot.connection.poll():
                try:
                    response = slot.connection.recv()
                except (EOFError, OSError):
                    response = {"ok": False, "error": "worker disconnected"}
                if time.monotonic() - slot.started >= self.job_timeout:
                    response = {"ok": False, "error": "handler deadline"}
                if response.get("ok"):
                    try:
                        accepted = queue.complete(slot.lease, response["result"])
                    except (ValueError, TypeError) as exc:
                        queue.fail(slot.lease, f"invalid worker output: {exc}"[:4096])
                        self._counters["failed_attempts_total"] += 1
                    else:
                        self._counters["completed_total" if accepted else "stale_results_total"] += 1
                else:
                    queue.fail(slot.lease, str(response.get("error", "worker failed"))[:4096])
                    self._counters["failed_attempts_total"] += 1
                slot.lease = None
            if not slot.process.is_alive():
                if slot.lease is not None:
                    queue.fail(slot.lease, "worker died")
                    self._counters["failed_attempts_total"] += 1
                slot = self._replace(slots, index, context)
            if dispatch and slot.lease is None and queue.stats()["ready"]:
                lease = queue.claim()
                if lease is not None:
                    try:
                        slot.connection.send(lease.payload)
                    except (EOFError, BrokenPipeError, OSError):
                        queue.fail(lease, "worker dispatch failed")
                        self._counters["failed_attempts_total"] += 1
                        self._replace(slots, index, context)
                    else:
                        slot.lease = lease
                        slot.started = time.monotonic()

    def _run(self) -> None:
        slots: list[Slot] = []
        store: Queue | None = None
        try:
            store = Queue(self.path, **self._options)
            context = mp.get_context("spawn")
            for _ in range(self.workers):
                slots.append(_start(context, self._handler, self._result_limit))
            self._started_at = time.monotonic()
            with self._guard:
                self._pids = tuple(s.process.pid for s in slots)
                self._accepting = not self._closing
            self._ready.set()
            while True:
                self._wake.clear()
                with self._guard:
                    closing, deadline = self._closing, self._deadline
                if closing and time.monotonic() >= deadline:
                    break
                for _ in range(16):
                    try:
                        command = self._mailbox.get_nowait()
                    except channels.Empty:
                        break
                    self._counters["commands_total"] += 1
                    try:
                        value = self._execute(store, command, slots)
                    except Exception as exc:
                        self._counters["command_errors"] += 1
                        self._reply(command, error=exc)
                        # Storage failures invalidate readiness; leave durable state
                        # for a supervised restart instead of continuing ambiguously.
                        if isinstance(exc, sqlite3.Error):
                            raise
                    else:
                        self._reply(command, value=value)
                    finally:
                        self._mailbox.task_done()
                self._tick(store, slots, context, dispatch=True)
                if closing and self._mailbox.empty():
                    stats = store.stats()
                    if stats["ready"] == 0 and stats["leased"] == 0:
                        break
                self._wake.wait(timeout=0.002)
        except BaseException as exc:
            with self._guard:
                self._fatal = exc
        finally:
            with self._guard:
                self._accepting = False
            self._ready.set()
            while True:
                try:
                    command = self._mailbox.get_nowait()
                except channels.Empty:
                    break
                self._reply(command, error=Busy("queue owner stopped before executing command"))
                self._mailbox.task_done()
            for slot in slots:
                try:
                    _stop(slot)
                except (ValueError, OSError):
                    pass
            if store is not None:
                store.close()
            with self._guard:
                self._pids = ()

    def __enter__(self) -> Broker:
        return self.start()

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None:
        self.close()
