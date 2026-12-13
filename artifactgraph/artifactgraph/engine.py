from __future__ import annotations

from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import signal
import shutil
import stat
import sys
import tempfile
import threading
import time
import unicodedata


VERSION = "artifactgraph-operations-v1"
ENGINE_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
OPERATIONS = {"normalize_jsonl", "merge_jsonl", "sha256", "report"}
IDENTIFIER = re.compile(r"[A-Za-z0-9_.-]{1,100}\Z")
DIGEST = re.compile(r"[a-f0-9]{64}\Z")


class PipelineError(ValueError):
    pass


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode("utf-8")


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise PipelineError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _decode(data):
    def invalid(value):
        raise PipelineError(f"non-finite JSON number: {value}")
    try:
        return json.loads(data, object_pairs_hook=_pairs, parse_constant=invalid)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise PipelineError(f"invalid JSON: {exc}") from exc


def _relative(value):
    if not isinstance(value, str) or not value or "\\" in value or "\x00" in value:
        raise PipelineError("paths must be nonempty portable relative paths")
    try:
        value.encode("utf-8")
    except UnicodeError as exc:
        raise PipelineError("paths must be valid UTF-8") from exc
    path = PurePosixPath(value)
    if path.is_absolute() or any(part in ("", ".", "..") for part in value.split("/")):
        raise PipelineError(f"unsafe relative path: {value}")
    return path.as_posix()


def _portable(path):
    """Conservatively reject aliases on case-insensitive, normalizing volumes."""
    return PurePosixPath(unicodedata.normalize("NFC", str(path).casefold()))


def _safe(root, relative):
    relative = _relative(relative)
    current = root
    for part in PurePosixPath(relative).parts:
        current = current / part
        if current.is_symlink():
            raise PipelineError(f"symlink below configured root is unsupported: {relative}")
    return current


def _positive(name, value, maximum=None):
    if isinstance(value, bool) or not isinstance(value, int) or value < 1 or (maximum and value > maximum):
        raise PipelineError(f"{name} must be a positive integer" + (f" <= {maximum}" if maximum else ""))
    return value


@contextmanager
def _exclusive(root):
    root.mkdir(parents=True, exist_ok=True)
    lock = _safe(root, ".artifactgraph.lock")
    with lock.open("a+b") as handle:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise PipelineError(f"another pipeline owns {root}") from exc
        yield


def _regular(path):
    if path.is_symlink() or not stat.S_ISREG(path.stat().st_mode):
        raise PipelineError(f"regular input file required: {path.name}")


def _copy_hash(source, destination, limit):
    _regular(source)
    digest = hashlib.sha256()
    size = 0
    with source.open("rb") as incoming, destination.open("wb") as outgoing:
        while chunk := incoming.read(min(65536, limit + 1 - size)):
            size += len(chunk)
            if size > limit:
                raise PipelineError("input/output byte budget exceeded")
            digest.update(chunk)
            outgoing.write(chunk)
        outgoing.flush()
        os.fsync(outgoing.fileno())
    return digest.hexdigest(), size


def _hash(path, limit):
    _regular(path)
    digest, size = hashlib.sha256(), 0
    with path.open("rb") as stream:
        while chunk := stream.read(min(65536, limit + 1 - size)):
            size += len(chunk)
            if size > limit:
                raise PipelineError("cached object exceeds output limit")
            digest.update(chunk)
    return digest.hexdigest(), size


def _atomic_copy(source, target, limit):
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".stage-", dir=target.parent)
    os.close(fd)
    temporary = Path(name)
    try:
        digest, size = _copy_hash(source, temporary, limit)
        os.replace(temporary, target)
        return digest, size
    finally:
        temporary.unlink(missing_ok=True)


@dataclass(frozen=True)
class Task:
    id: str
    deps: tuple[str, ...]
    inputs: tuple[str, ...]
    operation: str
    output: str


def _tasks(manifest):
    if not isinstance(manifest, dict) or set(manifest) != {"tasks"}:
        raise PipelineError("manifest must contain exactly 'tasks'")
    rows = manifest["tasks"]
    if not isinstance(rows, list) or not 1 <= len(rows) <= 10000:
        raise PipelineError("tasks must contain 1..10000 entries")
    tasks, outputs, output_directories = {}, set(), set()
    for row in rows:
        if not isinstance(row, dict) or set(row) - {"id", "deps", "inputs", "operation", "output"}:
            raise PipelineError("unknown task field or non-object task")
        if not {"id", "operation", "output"}.issubset(row):
            raise PipelineError("task requires id, operation, output")
        identifier = row["id"]
        if not isinstance(identifier, str) or not IDENTIFIER.fullmatch(identifier) or identifier in tasks:
            raise PipelineError("task IDs must be unique safe identifiers")
        deps, inputs = row.get("deps", []), row.get("inputs", [])
        if not isinstance(deps, list) or not all(isinstance(x, str) for x in deps) or len(set(deps)) != len(deps):
            raise PipelineError("dependencies must be unique string IDs")
        if not isinstance(inputs, list) or len(inputs) > 32:
            raise PipelineError("inputs must be a list of at most 32 paths")
        inputs = tuple(_relative(x) for x in inputs)
        output = _relative(row["output"])
        canonical_path = _portable(output)
        parents = {p for p in canonical_path.parents if str(p) != "."}
        if (len(parents) > 64 or canonical_path in outputs or canonical_path in output_directories
                or str(canonical_path).startswith(".artifactgraph") or parents.intersection(outputs)):
            raise PipelineError("outputs must be unique, non-overlapping paths")
        if not isinstance(row["operation"], str) or row["operation"] not in OPERATIONS:
            raise PipelineError("unknown operation")
        if not inputs and not deps:
            raise PipelineError("task must have at least one input or dependency")
        outputs.add(canonical_path)
        output_directories.update(parents)
        tasks[identifier] = Task(identifier, tuple(deps), inputs, row["operation"], output)
    successors = {name: [] for name in tasks}
    indegree = {name: len(task.deps) for name, task in tasks.items()}
    for task in tasks.values():
        for dep in task.deps:
            if dep not in tasks:
                raise PipelineError(f"unknown dependency: {dep}")
            successors[dep].append(task.id)
    degrees = indegree.copy()
    ready = deque(name for name, degree in degrees.items() if degree == 0)
    visited = 0
    while ready:
        current = ready.popleft()
        visited += 1
        for child in successors[current]:
            degrees[child] -= 1
            if not degrees[child]:
                ready.append(child)
    if visited != len(tasks):
        raise PipelineError("dependency cycle detected")
    return tasks, successors, indegree


class Cache:
    def __init__(self, root, quota, output_limit):
        self.root, self.quota, self.output_limit = root, quota, output_limit
        for folder in ("blobs", "actions"):
            _safe(root, folder).mkdir(exist_ok=True)
            for path in (root / folder).iterdir():
                if path.name.startswith((".stage-", ".meta-")):
                    _regular(path)
                    path.unlink()
        self.lock = threading.Lock()
        self.bytes = 0
        for folder in ("blobs", "actions"):
            for path in (root / folder).iterdir():
                _regular(path)
                self.bytes += path.stat().st_size
        if self.bytes > quota:
            raise PipelineError("existing cache exceeds configured quota")

    def lookup(self, key):
        try:
            meta_path = _safe(self.root, f"actions/{key}.json")
            if meta_path.stat().st_size > 1024:
                return None
            encoded = meta_path.read_bytes()
            metadata = _decode(encoded)
            digest = metadata.get("sha256")
            if not isinstance(digest, str) or not DIGEST.fullmatch(digest):
                return None
            blob = _safe(self.root, f"blobs/{digest}")
            observed, size = _hash(blob, self.output_limit)
            if observed == digest and encoded == self._metadata(key, digest, size):
                return blob, digest, size
            return None
        except (OSError, ValueError, AttributeError):
            return None

    @staticmethod
    def _metadata(key, digest, size):
        entry = {"action_key": key, "sha256": digest, "bytes": size}
        return _json({**entry, "checksum": hashlib.sha256(_json(entry)).hexdigest()})

    def publish(self, key, source, digest, size):
        metadata = self._metadata(key, digest, size)
        blob = _safe(self.root, f"blobs/{digest}")
        action = _safe(self.root, f"actions/{key}.json")
        with self.lock:
            previous_blob = blob.stat().st_size if blob.exists() else 0
            previous_action = action.stat().st_size if action.exists() else 0
            required = self.bytes + size + len(metadata) - previous_blob - previous_action
            if required > self.quota:
                raise PipelineError("cache quota exceeded; no entry published")
            copied_digest, copied_size = _atomic_copy(source, blob, self.output_limit)
            if copied_digest != digest or copied_size != size:
                raise PipelineError("staged output changed before cache publication")
            if os.environ.get("ARTIFACTGRAPH_FAULT") == "after_blob_publish":
                os.kill(os.getpid(), signal.SIGKILL)
            fd, name = tempfile.mkstemp(prefix=".meta-", dir=action.parent)
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(metadata)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(name, action)
            finally:
                Path(name).unlink(missing_ok=True)
            self.bytes = required


def _operate(operation, inputs, target, output_limit, line_limit):
    written = 0
    with target.open("wb") as out:
        def write(data):
            nonlocal written
            if written + len(data) > output_limit:
                raise PipelineError("output byte budget exceeded")
            out.write(data)
            written += len(data)
        if operation in {"normalize_jsonl", "merge_jsonl"}:
            for _, path, _, _ in inputs:
                with path.open("rb") as stream:
                    while line := stream.readline(line_limit + 1):
                        if len(line) > line_limit:
                            raise PipelineError("JSONL record exceeds line byte limit")
                        if not line.strip():
                            raise PipelineError("blank JSONL record")
                        record = _decode(line)
                        if not isinstance(record, dict):
                            raise PipelineError("JSONL records must be objects")
                        write(_json(record) + b"\n")
        elif operation == "sha256":
            records = [{"sha256": digest, "bytes": size} for _, _, digest, size in inputs]
            write(_json({"inputs": records, "combined_sha256": hashlib.sha256(_json(records)).hexdigest()}) + b"\n")
        else:
            records = []
            for label, path, digest, size in inputs:
                lines = 0
                with path.open("rb") as stream:
                    while chunk := stream.read(65536):
                        lines += chunk.count(b"\n")
                records.append({"input": label, "sha256": digest, "bytes": size, "newline_count": lines})
            write(_json({"files": records, "total_bytes": sum(r["bytes"] for r in records)}) + b"\n")
        out.flush()
        os.fsync(out.fileno())


def run_pipeline(manifest_path, *, workspace, output, cache, workers=2, no_cache=False,
                 max_input_bytes=32 * 1024 * 1024, max_output_bytes=32 * 1024 * 1024,
                 max_record_bytes=65536, cache_bytes=256 * 1024 * 1024):
    _positive("workers", workers, 16)
    for name, value in (("input bytes", max_input_bytes), ("output bytes", max_output_bytes),
                        ("record bytes", max_record_bytes), ("cache bytes", cache_bytes)):
        _positive(name, value)
    manifest_path = Path(manifest_path).resolve()
    _regular(manifest_path)
    if manifest_path.stat().st_size > 1024 * 1024:
        raise PipelineError("manifest exceeds 1 MiB")
    raw = manifest_path.read_bytes()
    tasks, successors, indegree = _tasks(_decode(raw))
    workspace, output, cache = (Path(x).expanduser().resolve() for x in (workspace, output, cache))
    src, out, store = map(_portable, (workspace, output, cache))
    if (src.is_relative_to(out) or src.is_relative_to(store)
            or store.is_relative_to(out) or out.is_relative_to(store)):
        raise PipelineError("workspace/output/cache roots must not destructively overlap")
    if any(_portable(manifest_path).is_relative_to(root) for root in (out, store)):
        raise PipelineError("manifest must be outside the output and cache roots")
    for task in tasks.values():
        for name in task.inputs:
            path = _safe(workspace, name)
            if not path.exists():
                raise PipelineError(f"missing input: {name}")
            _regular(path)
            # Inputs must not reference outputs/cache through a nested workspace.
            if any(_portable(path).is_relative_to(root) for root in (out, store)):
                raise PipelineError("source inputs cannot reference output/cache directories")
        _safe(output, task.output)
    results = {}
    started = time.perf_counter()
    with ExitStack() as stack:
        stack.enter_context(_exclusive(output))
        for stale in output.glob(".artifactgraph-stage-*"):
            if stale.is_symlink() or not stale.is_dir():
                raise PipelineError("unsafe reserved staging path")
            shutil.rmtree(stale)
        cache_store = None
        if not no_cache:
            stack.enter_context(_exclusive(cache))
            cache_store = Cache(cache, cache_bytes, max_output_bytes)

        def execute(task):
            task_started = time.perf_counter()
            with tempfile.TemporaryDirectory(prefix=".artifactgraph-stage-", dir=output) as directory:
                stage = Path(directory)
                inputs = []
                budget = max_input_bytes
                sources = [(name, _safe(workspace, name), None) for name in task.inputs]
                sources += [(f"dep:{dep}", _safe(output, tasks[dep].output), results[dep]["sha256"]) for dep in task.deps]
                for index, (label, source, expected) in enumerate(sources):
                    destination = stage / str(index)
                    digest, size = _copy_hash(source, destination, budget)
                    if expected is not None and expected != digest:
                        raise PipelineError("dependency output changed after publication")
                    budget -= size
                    inputs.append((label, destination, digest, size))
                key = hashlib.sha256(_json({"version": VERSION, "engine_sha256": ENGINE_SHA256,
                    "python": [sys.implementation.name, *sys.version_info[:3]], "operation": task.operation,
                    "max_record_bytes": max_record_bytes,
                    "inputs": [{"label": name, "sha256": digest, "bytes": size}
                               for name, _, digest, size in inputs]})).hexdigest()
                hit = cache_store.lookup(key) if cache_store else None
                if hit:
                    source, digest, size = hit
                else:
                    source = stage / "result"
                    _operate(task.operation, inputs, source, max_output_bytes, max_record_bytes)
                    digest, size = _hash(source, max_output_bytes)
                    if cache_store:
                        cache_store.publish(key, source, digest, size)
                observed, actual_size = _atomic_copy(source, _safe(output, task.output), max_output_bytes)
                if observed != digest or actual_size != size:
                    raise PipelineError("cached/staged object changed during output publication")
                return {"id": task.id, "key": key, "output": task.output, "sha256": digest,
                        "bytes": size, "cache_hit": hit is not None,
                        "seconds": time.perf_counter() - task_started}

        ready = deque(name for name, degree in indegree.items() if not degree)
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="artifactgraph") as pool:
            pending = {}
            while ready or pending:
                while ready and len(pending) < workers:
                    name = ready.popleft()
                    pending[pool.submit(execute, tasks[name])] = name
                done, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    name = pending.pop(future)
                    try:
                        results[name] = future.result()
                    except Exception as exc:
                        for remaining in pending:
                            remaining.cancel()
                        raise PipelineError(f"task {name}: {exc}") from exc
                    for child in successors[name]:
                        indegree[child] -= 1
                        if indegree[child] == 0:
                            ready.append(child)
    ordered = [results[name] for name in tasks]
    hits = sum(row["cache_hit"] for row in ordered)
    return {"status": "passed", "tasks": len(tasks), "executed": len(tasks) - hits,
            "cache_hits": hits, "workers": workers, "elapsed_seconds": time.perf_counter() - started,
            "manifest_sha256": hashlib.sha256(raw).hexdigest(), "operation_version": VERSION,
            "results": ordered}
