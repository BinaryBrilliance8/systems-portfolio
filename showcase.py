"""Run a local event-to-profile workflow with only the Python standard library."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parent
for name in ("replayforge", "artifactgraph", "leasequeue"):
    sys.path.insert(0, str(ROOT / name))

from artifactgraph import run_pipeline
from leasequeue import Queue
from leasequeue.engine import Broker
from replayforge import compile_snapshot, read_manifest


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def save(path: Path, data: dict) -> None:
    path.write_text(json.dumps(data, sort_keys=True, indent=2) + "\n", encoding="utf-8")


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def replay(run: Path) -> tuple[Path, dict]:
    data = (ROOT / "replayforge/examples/events.jsonl").read_bytes().rstrip(b"\n")
    source = run / "events.jsonl"
    with source.open("wb") as stream:
        stream.write(data + b"\n")
        for entity, record in [("dan", {"plan": "free", "age": 21}),
                               ("eve", {"plan": None, "age": "unknown"}),
                               ("frank", {"age": 32})]:
            row = {"entity_id": entity, "version": 1, "event_id": entity + "-1",
                   "op": "upsert", "payload": record}
            stream.write((json.dumps(row) + "\n").encode())
    store = run / "snapshots"
    compile_snapshot(source, store, chunk_records=2, fan_in=2)
    manifest = read_manifest(store)
    require(sha(source) == manifest["input_sha256"], "Unexpected source digest")
    for key in ("snapshot", "quarantine"):
        require(sha(store / manifest[key]) == manifest[key + "_sha256"], f"Bad {key} digest")
    counts = manifest["counts"]
    for field, expected in {"input_records": 10, "live_entities": 4, "identical_duplicates": 1,
                            "conflicting_records": 2, "conflicting_groups": 1, "tombstones": 1}.items():
        require(counts[field] == expected, f"Unexpected {field} count")
    return (store / manifest["snapshot"]).parent, counts


def materialize(run: Path, workspace: Path) -> tuple[list[dict], dict]:
    graph = run / "pipeline.json"
    save(graph, {"tasks": [
        {"id": "clean", "operation": "normalize_jsonl", "inputs": ["snapshot.jsonl"],
         "output": "clean.jsonl"},
        {"id": "conflicts", "operation": "normalize_jsonl", "inputs": ["quarantine.jsonl"],
         "output": "diagnostics.jsonl"},
        {"id": "digest", "operation": "sha256", "deps": ["clean"], "output": "digest.json"},
        {"id": "report", "operation": "report", "deps": ["clean", "conflicts", "digest"],
         "output": "report.json"}
    ]})
    # Use separate destination trees so the warm run must rematerialize every file.
    for mode in ("cold", "warm"):
        result = run_pipeline(graph, workspace=workspace, output=run / mode,
                              cache=run / "cache", workers=2)
        save(run / f"{mode}.json", result)
        require(result["cache_hits"] == (4 if mode == "warm" else 0), "Unexpected cache reuse")
        for action in result["results"]:
            require(sha(run / mode / action["output"]) == action["sha256"], "Bad action output")
    for action in result["results"]:
        require(sha(run / "cold" / action["output"]) == action["sha256"], "Warm output drift")
    clean = run / "warm/clean.jsonl"
    digest = json.loads((run / "warm/digest.json").read_bytes())["inputs"][0]["sha256"]
    require(sha(clean) == digest, "DAG digest mismatch")
    rows = [json.loads(line) for line in clean.read_bytes().splitlines()]
    require([row["entity_id"] for row in rows] == ["alice", "dan", "eve", "frank"],
            "An entity was lost or resurrected")
    require(rows[0]["payload"] == {"plan": "pro"}, "Stale record won")
    return [row["payload"] for row in rows], {"actions": result["tasks"],
            "warm_hits": result["cache_hits"], "clean_sha256": digest}


def profile(run: Path, records: list[dict], digest: str) -> dict:
    db = run / "jobs.sqlite"
    job_id = "profile-" + digest
    payload = {"task": "profile_records", "records": records}
    with Broker(db, workers=2) as broker:
        def call(operation, *args):
            return broker.submit(operation, *args).result(timeout=10)

        require(call("enqueue", job_id, payload)["inserted"], "Missing admission")
        require(not call("enqueue", job_id, payload)["inserted"], "Duplicate was accepted")
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            job = call("get", job_id)
            if job["status"] in {"done", "dead"}:
                break
            time.sleep(.01)
        else:
            raise TimeoutError("Workers did not finish")
        require(job["status"] == "done", f"Unexpected worker error {job['error']}")
    with Queue(db) as queue:
        persisted = queue.result(job_id)
        require(persisted == job["result"] and persisted is not None, "Result lost on reopen")
        require(not queue.enqueue(job_id, payload), "Duplicate accepted on reopen")
    require(persisted["rows"] == 4, "Wrong row count")
    require(persisted["columns"] == {
        "age": {"missing": 1, "nulls": 0, "present": 3, "types": {"integer": 2, "string": 1}},
        "plan": {"missing": 1, "nulls": 1, "present": 3, "types": {"string": 2, "null": 1}},
    }, "Unexpected field profile")
    return {"profile": persisted, "duplicate_suppressed": True, "verified_after_reopen": True}


def main() -> None:
    if sys.version_info < (3, 11):
        raise SystemExit("Use Python 3.11 or newer on macOS or Linux")
    for key in ("REPLAYFORGE_FAULT", "ARTIFACTGRAPH_FAULT", "LEASEQUEUE_FAULT"):
        os.environ.pop(key, None)
    work = ROOT / "work"
    work.mkdir(exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix="showcase-", dir=work))
    print(f"Run directory  {run}", flush=True)
    workspace, counts = replay(run)
    print(f"ReplayForge    {counts['input_records']} events → {counts['live_entities']} live records")
    records, graph = materialize(run, workspace)
    print(f"ArtifactGraph  {graph['warm_hits']}/{graph['actions']} actions reused, hashes verified")
    jobs = profile(run, records, graph["clean_sha256"])
    print("LeaseQueue     Profile persisted, duplicate suppressed, verified after DB reopen")
    report = {"status": "passed", "replayforge": counts, "artifactgraph": graph, "leasequeue": jobs}
    save(run / "summary.json", report)
    print(f"PASS           {run / 'summary.json'}")


if __name__ == "__main__":
    main()
