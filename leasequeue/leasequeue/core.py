"""Single-owner durable queue; workers never open the database.

The queue guarantees fenced, transactional result publication, not exactly-once
execution or exactly-once external effects. Locks are advisory and local-host.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import json
import math
import os
from pathlib import Path
import signal
import sqlite3
import time
from typing import Callable, Iterator


class Conflict(ValueError):
    """An existing job ID was reused with a different canonical payload."""


class CapacityExceeded(RuntimeError):
    """The admission or retained-row limit would be exceeded."""


class QueueBusy(RuntimeError):
    """Another coordinator owns this queue's advisory lock."""


@dataclass(frozen=True)
class Lease:
    job_id: str
    payload: dict
    epoch: int
    generation: int


def canonical_json(value: dict, max_bytes: int = 65536) -> str:
    """Validate a JSON object and produce its deterministic UTF-8 encoding."""
    if not isinstance(value, dict):
        raise ValueError("payload/result must be a JSON object")

    def validate(item: object, depth: int = 0) -> None:
        if depth > 64:
            raise ValueError("JSON nesting exceeds 64 levels or contains a cycle")
        if isinstance(item, dict):
            for key, child in item.items():
                if not isinstance(key, str):
                    raise ValueError("JSON object keys must be strings")
                validate(child, depth + 1)
        elif isinstance(item, list):
            for child in item:
                validate(child, depth + 1)
        elif item is not None and not isinstance(item, (str, bool, int, float)):
            raise ValueError("unsupported JSON value type")

    try:
        validate(value)
        encoded = json.dumps(value, sort_keys=True, separators=(",", ":"),
                             ensure_ascii=False, allow_nan=False)
        size = len(encoded.encode("utf-8"))
    except (TypeError, OverflowError, RecursionError) as exc:
        raise ValueError("invalid JSON object") from exc
    if size > max_bytes:
        raise ValueError(f"JSON object exceeds {max_bytes} encoded bytes")
    return encoded


def _positive_int(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 < value < 2**63:
        raise ValueError(f"{name} must be a positive signed-64-bit integer")
    return value


def _job_id(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("job_id must be a nonempty string")
    if len(value.encode("utf-8")) > 128:
        raise ValueError("job_id exceeds 128 UTF-8 bytes")
    return value


def _finite_number(name: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    try:
        converted = float(value)
    except (ValueError, OverflowError) as exc:
        raise ValueError(f"{name} must be a finite number") from exc
    if not math.isfinite(converted):
        raise ValueError(f"{name} must be a finite number")
    return converted


def _wal_is_fixed(version: tuple[int, ...]) -> bool:
    return (version >= (3, 51, 3)
            or (3, 44, 6) <= version < (3, 45, 0)
            or (3, 50, 7) <= version < (3, 51, 0))


def _fault(point: str) -> None:
    # Deliberately opt-in fault injection for subprocess tests only.
    if os.environ.get("LEASEQUEUE_FAULT") == point:
        os.kill(os.getpid(), signal.SIGKILL)


class Queue:
    """A local, single-thread-owned SQLite queue with bounded retained state.

    Committed IDs are retained and remain idempotent until this database is
    explicitly removed. Completion results share the queue's transaction.
    Every constructor begins a new epoch and revokes previous active leases.
    """

    def __init__(self, path: str | os.PathLike[str], *, max_pending: int = 10000,
                 max_total_jobs: int = 100000, max_payload_bytes: int = 65536,
                 max_attempts: int = 3, lease_seconds: float = 30,
                 journal_mode: str = "DELETE", clock: Callable[[], float] = time.monotonic):
        self.max_pending = _positive_int("max_pending", max_pending)
        self.max_total_jobs = _positive_int("max_total_jobs", max_total_jobs)
        self.max_payload_bytes = _positive_int("max_payload_bytes", max_payload_bytes)
        self.max_attempts = _positive_int("max_attempts", max_attempts)
        self.lease_seconds = _finite_number("lease_seconds", lease_seconds)
        if self.lease_seconds <= 0:
            raise ValueError("lease_seconds must be finite and positive")
        if not callable(clock):
            raise ValueError("clock must be callable")
        self._clock = clock
        if not isinstance(journal_mode, str) or journal_mode.upper() not in {"DELETE", "WAL"}:
            raise ValueError("journal_mode must be DELETE or WAL")
        journal_mode = journal_mode.upper()
        if journal_mode == "WAL" and not _wal_is_fixed(sqlite3.sqlite_version_info):
            raise ValueError("WAL requires SQLite >=3.51.3, 3.44.6 in the 3.44 branch, "
                             "or 3.50.7 in the 3.50 branch; linked version is "
                             + sqlite3.sqlite_version)
        self.path = Path(path).expanduser().resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._connection: sqlite3.Connection | None = None
        self._lock_file = None
        try:
            self._lock_file = open(str(self.path) + ".lock", "a+b")
            try:
                fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise QueueBusy(f"queue already owned: {self.path}") from exc
            self._connection = sqlite3.connect(self.path, isolation_level=None, timeout=5)
            self._connection.row_factory = sqlite3.Row
            actual_mode = self._connection.execute(f"PRAGMA journal_mode={journal_mode}").fetchone()[0]
            if actual_mode.upper() != journal_mode:
                raise RuntimeError(f"requested {journal_mode}, SQLite selected {actual_mode}")
            self._connection.execute("PRAGMA synchronous=" + ("FULL" if journal_mode == "WAL" else "EXTRA"))
            self._connection.execute("PRAGMA busy_timeout=5000")
            with self._transaction() as db:
                db.execute("""CREATE TABLE IF NOT EXISTS queue_meta (
                    id INTEGER PRIMARY KEY CHECK(id=1), schema_version INTEGER NOT NULL,
                    epoch INTEGER NOT NULL)""")
                db.execute("INSERT OR IGNORE INTO queue_meta VALUES (1, 1, 0)")
                meta = db.execute("SELECT schema_version, epoch FROM queue_meta WHERE id=1").fetchone()
                if meta["schema_version"] != 1 or meta["epoch"] >= 2**63 - 1:
                    raise RuntimeError("unsupported schema or exhausted coordinator epoch")
                db.execute("""CREATE TABLE IF NOT EXISTS jobs (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT NOT NULL UNIQUE, payload TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('ready','leased','done','dead')),
                    attempts INTEGER NOT NULL DEFAULT 0,
                    generation INTEGER NOT NULL DEFAULT 0,
                    epoch INTEGER NOT NULL DEFAULT 0, lease_until REAL,
                    result TEXT, error TEXT)""")
                db.execute("CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(status, seq)")
                db.execute("CREATE INDEX IF NOT EXISTS jobs_expiry ON jobs(status, lease_until)")
                db.execute("""CREATE TABLE IF NOT EXISTS queue_counts (
                    id INTEGER PRIMARY KEY CHECK(id=1), total INTEGER NOT NULL,
                    pending INTEGER NOT NULL, ready INTEGER NOT NULL,
                    leased INTEGER NOT NULL, done INTEGER NOT NULL, dead INTEGER NOT NULL)""")
                # Reconcile once per startup; admission must not scan retained history.
                db.execute("""INSERT OR REPLACE INTO queue_counts
                    SELECT 1, COUNT(*), COALESCE(SUM(status IN ('ready','leased')),0),
                        COALESCE(SUM(status='ready'),0), COALESCE(SUM(status='leased'),0),
                        COALESCE(SUM(status='done'),0), COALESCE(SUM(status='dead'),0)
                    FROM jobs""")
                db.execute("""CREATE TRIGGER IF NOT EXISTS leasequeue_count_insert
                    AFTER INSERT ON jobs BEGIN
                    UPDATE queue_counts SET total=total+1,
                        pending=pending+(NEW.status IN ('ready','leased')),
                        ready=ready+(NEW.status='ready'), leased=leased+(NEW.status='leased'),
                        done=done+(NEW.status='done'), dead=dead+(NEW.status='dead') WHERE id=1;
                    END""")
                db.execute("""CREATE TRIGGER IF NOT EXISTS leasequeue_count_delete
                    AFTER DELETE ON jobs BEGIN
                    UPDATE queue_counts SET total=total-1,
                        pending=pending-(OLD.status IN ('ready','leased')),
                        ready=ready-(OLD.status='ready'), leased=leased-(OLD.status='leased'),
                        done=done-(OLD.status='done'), dead=dead-(OLD.status='dead') WHERE id=1;
                    END""")
                db.execute("""CREATE TRIGGER IF NOT EXISTS leasequeue_count_status
                    AFTER UPDATE OF status ON jobs BEGIN
                    UPDATE queue_counts SET
                        pending=pending+(NEW.status IN ('ready','leased'))-(OLD.status IN ('ready','leased')),
                        ready=ready+(NEW.status='ready')-(OLD.status='ready'),
                        leased=leased+(NEW.status='leased')-(OLD.status='leased'),
                        done=done+(NEW.status='done')-(OLD.status='done'),
                        dead=dead+(NEW.status='dead')-(OLD.status='dead') WHERE id=1;
                    END""")
                self.epoch = meta["epoch"] + 1
                db.execute("UPDATE queue_meta SET epoch=? WHERE id=1", (self.epoch,))
                db.execute("""UPDATE jobs SET status=CASE WHEN attempts>=? THEN 'dead' ELSE 'ready' END,
                    lease_until=NULL, error='coordinator restarted' WHERE status='leased'""",
                           (self.max_attempts,))
                db.execute("UPDATE jobs SET status='dead', error='attempt limit reached' "
                           "WHERE status='ready' AND attempts>=?", (self.max_attempts,))
            _fault("after_recover_commit")
        except BaseException:
            self.close()
            raise

    def _db(self) -> sqlite3.Connection:
        if self._connection is None:
            raise RuntimeError("queue is closed")
        return self._connection

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        db = self._db()
        db.execute("BEGIN IMMEDIATE")
        try:
            yield db
            db.execute("COMMIT")
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise

    def _now(self) -> float:
        return _finite_number("clock result", self._clock())

    def _reclaim(self, db: sqlite3.Connection, now: float) -> int:
        return db.execute("""UPDATE jobs
            SET status=CASE WHEN attempts>=? THEN 'dead' ELSE 'ready' END,
                lease_until=NULL, error='lease expired'
            WHERE status='leased' AND lease_until<=?""", (self.max_attempts, now)).rowcount

    def enqueue(self, job_id: str, payload: dict) -> bool:
        return self.enqueue_many([(job_id, payload)]) == 1

    def enqueue_many(self, items: list[tuple[str, dict]]) -> int:
        self._db()
        if not isinstance(items, list) or len(items) > 256:
            raise ValueError("items must be a list containing at most 256 pairs")
        prepared: dict[str, str] = {}
        for item in items:
            if not isinstance(item, (tuple, list)) or len(item) != 2:
                raise ValueError("each item must be a (job_id, payload) pair")
            job_id = _job_id(item[0])
            payload = canonical_json(item[1], self.max_payload_bytes)
            if job_id in prepared and prepared[job_id] != payload:
                raise Conflict(f"conflicting duplicate within batch: {job_id}")
            prepared[job_id] = payload
        if not prepared:
            return 0
        with self._transaction() as db:
            new: list[tuple[str, str]] = []
            for job_id, payload in prepared.items():
                existing = db.execute("SELECT payload FROM jobs WHERE job_id=?", (job_id,)).fetchone()
                if existing is None:
                    new.append((job_id, payload))
                elif existing["payload"] != payload:
                    raise Conflict(f"job ID has a different payload: {job_id}")
            if new:
                counts = db.execute("SELECT total,pending FROM queue_counts WHERE id=1").fetchone()
                if counts["total"] + len(new) > self.max_total_jobs:
                    raise CapacityExceeded("retained-row capacity reached; terminal IDs are not deleted")
                if counts["pending"] + len(new) > self.max_pending:
                    raise CapacityExceeded("pending-job capacity reached")
                db.executemany("INSERT INTO jobs(job_id,payload,status) VALUES (?,?,'ready')", new)
            _fault("before_enqueue_commit")
        _fault("after_enqueue_commit")
        return len(new)

    def claim(self) -> Lease | None:
        with self._transaction() as db:
            now = self._now()
            deadline = now + self.lease_seconds
            if not math.isfinite(deadline):
                raise ValueError("lease deadline is not finite")
            self._reclaim(db, now)
            row = db.execute("SELECT job_id,payload,generation FROM jobs "
                             "WHERE status='ready' ORDER BY seq LIMIT 1").fetchone()
            if row is None:
                lease = None
            else:
                generation = row["generation"] + 1
                db.execute("""UPDATE jobs SET status='leased', attempts=attempts+1,
                    generation=?, epoch=?, lease_until=? WHERE job_id=?""",
                           (generation, self.epoch, deadline, row["job_id"]))
                lease = Lease(row["job_id"], json.loads(row["payload"]), self.epoch, generation)
        _fault("after_claim_commit")
        return lease

    def _lease_key(self, lease: Lease) -> tuple[str, int, int]:
        if not isinstance(lease, Lease):
            raise ValueError("lease must be a Lease")
        return (_job_id(lease.job_id), _positive_int("lease epoch", lease.epoch),
                _positive_int("lease generation", lease.generation))

    def complete(self, lease: Lease, result: dict) -> bool:
        key = self._lease_key(lease)
        encoded = canonical_json(result, self.max_payload_bytes)
        with self._transaction() as db:
            now = self._now()
            self._reclaim(db, now)
            changed = db.execute("""UPDATE jobs SET status='done', result=?, error=NULL,
                lease_until=NULL WHERE job_id=? AND epoch=? AND generation=?
                AND status='leased' AND epoch=? AND lease_until>?""",
                                (encoded, *key, self.epoch, now)).rowcount
            _fault("before_complete_commit")
        _fault("after_complete_commit")
        return changed == 1

    def fail(self, lease: Lease, error: str) -> bool:
        key = self._lease_key(lease)
        if not isinstance(error, str) or len(error) > 4096:
            raise ValueError("error must be a string of at most 4096 characters")
        with self._transaction() as db:
            now = self._now()
            self._reclaim(db, now)
            changed = db.execute("""UPDATE jobs SET status=CASE WHEN attempts>=? THEN 'dead' ELSE 'ready' END,
                error=?, lease_until=NULL WHERE job_id=? AND epoch=? AND generation=?
                AND status='leased' AND epoch=? AND lease_until>?""",
                                (self.max_attempts, error, *key, self.epoch, now)).rowcount
        return changed == 1

    def reclaim_expired(self) -> int:
        with self._transaction() as db:
            now = self._now()
            return self._reclaim(db, now)

    def stats(self) -> dict[str, int]:
        return dict(self._db().execute(
            "SELECT ready,leased,done,dead,total FROM queue_counts WHERE id=1").fetchone())

    def result(self, job_id: str) -> dict | None:
        row = self._db().execute("SELECT result FROM jobs WHERE job_id=? AND status='done'",
                                 (_job_id(job_id),)).fetchone()
        return json.loads(row["result"]) if row else None

    def job(self, job_id: str) -> dict | None:
        """Read one job's metadata and bounded output; never return its input."""
        row = self._db().execute(
            "SELECT seq,job_id,status,attempts,generation,epoch,lease_until,result,error "
            "FROM jobs WHERE job_id=?", (_job_id(job_id),)).fetchone()
        if row is None:
            return None
        item = dict(row)
        item["result"] = json.loads(item["result"]) if item["result"] is not None else None
        return item

    def retry_dead(self, job_id: str) -> bool:
        """Explicitly reopen a dead job without reusing any previous generation.

        The attempt budget restarts; the generation does not. Old workers remain
        fenced even after a manual retry. Existing retained-row identity persists.
        """
        job_id = _job_id(job_id)
        with self._transaction() as db:
            row = db.execute("SELECT status FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            if row is None or row["status"] != "dead":
                return False
            pending = db.execute("SELECT pending FROM queue_counts WHERE id=1").fetchone()[0]
            if pending >= self.max_pending:
                raise CapacityExceeded("pending-job capacity reached")
            db.execute("UPDATE jobs SET status='ready',attempts=0,result=NULL,error=NULL,"
                       "lease_until=NULL WHERE job_id=?", (job_id,))
            return True

    def snapshot(self, *, limit: int = 1000, after_seq: int = 0) -> list[dict]:
        """Return at most 1,000 metadata rows, ordered by stable sequence ID.

        Pass the last returned seq as after_seq to read the next page.
        Payload, result, and error bodies are intentionally not materialized.
        """
        _positive_int("limit", limit)
        if limit > 1000:
            raise ValueError("snapshot limit cannot exceed 1000")
        if isinstance(after_seq, bool) or not isinstance(after_seq, int) or not 0 <= after_seq < 2**63:
            raise ValueError("after_seq must be a nonnegative signed-64-bit integer")
        return [dict(row) for row in self._db().execute(
            "SELECT seq,job_id,status,attempts,generation,epoch,lease_until "
            "FROM jobs WHERE seq>? ORDER BY seq LIMIT ?", (after_seq, limit))]

    def configuration(self) -> dict:
        db = self._db()
        return {"journal_mode": db.execute("PRAGMA journal_mode").fetchone()[0].upper(),
                "synchronous": db.execute("PRAGMA synchronous").fetchone()[0],
                "busy_timeout_ms": db.execute("PRAGMA busy_timeout").fetchone()[0],
                "sqlite_version": sqlite3.sqlite_version,
                "max_pending": self.max_pending, "max_total_jobs": self.max_total_jobs,
                "max_payload_bytes": self.max_payload_bytes,
                "max_attempts": self.max_attempts, "lease_seconds": self.lease_seconds}

    def close(self) -> None:
        try:
            if self._connection is not None:
                self._connection.close()
        finally:
            self._connection = None
            if self._lock_file is not None:
                self._lock_file.close()
                self._lock_file = None

    def __enter__(self) -> Queue:
        self._db()
        return self

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> None:
        self.close()
