"""Real HTTP integration, stopped-worker crash recovery and paired service load."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import platform
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

from leasequeue.client import Client, APIError
from leasequeue.worker import execute_job

TOKEN = "local-test-only-" + "a" * 40
ROOT = Path(__file__).resolve().parents[1]


class Server:
    def __init__(self, directory, workers=2, total=10000, pending=10000):
        self.directory = Path(directory)
        self.workers, self.total, self.pending = workers, total, pending
        self.process = None
        self.log = None
        self.metadata = None

    def start(self):
        self.directory.mkdir(parents=True, exist_ok=True)
        ready = self.directory / "ready.json"
        ready.unlink(missing_ok=True)
        self.log = (self.directory / "server.log").open("ab")
        env = dict(os.environ, LEASEQUEUE_TOKEN=TOKEN, PYTHONDONTWRITEBYTECODE="1")
        env.pop("LEASEQUEUE_FAULT", None)
        self.process = subprocess.Popen([sys.executable, "-m", "leasequeue", "serve", "--port", "0",
            "--db", str(self.directory / "queue.sqlite"), "--ready-file", str(ready),
            "--workers", str(self.workers), "--max-total-jobs", str(self.total),
            "--max-pending", str(self.pending)],
            cwd=ROOT, env=env, stdout=self.log, stderr=self.log, start_new_session=True)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError((self.directory / "server.log").read_text())
            if ready.exists():
                self.metadata = json.loads(ready.read_text())
                self.url = f"http://127.0.0.1:{self.metadata['port']}"
                try:
                    with urlopen(self.url + "/readyz", timeout=1) as response:
                        if response.status == 200:
                            self.client = Client(self.url, TOKEN)
                            return self
                except (OSError, URLError):
                    pass
            time.sleep(0.02)
        self.stop(kill=True)
        raise TimeoutError("HTTP service readiness deadline")

    def stop(self, kill=False):
        if self.process is not None and self.process.poll() is None:
            if kill:
                os.killpg(self.process.pid, signal.SIGKILL)
            else:
                self.process.terminate()
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait(timeout=5)
        if self.log is not None:
            self.log.close()
            self.log = None

    def __enter__(self):
        return self.start()

    def __exit__(self, *exc):
        self.stop()


def raw(server, method, path, body=None, authorized=True, content_type="application/json"):
    headers = {"Content-Type": content_type}
    if authorized:
        headers["Authorization"] = "Bearer " + TOKEN
    request = Request(server.url + path, data=body, headers=headers, method=method)
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, response.read()
    except HTTPError as error:
        return error.code, error.read()


def integration(directory):
    checks = []
    with Server(directory, total=200) as server:
        for name, method, path, body, auth, expected in [
            ("unauthorized", "GET", "/v1/stats", None, False, 401),
            ("invalid_json", "POST", "/v1/jobs", b"{", True, 400),
            ("duplicate_json_key", "POST", "/v1/jobs", b'{"id":"a","id":"b","payload":{}}', True, 400),
            ("nan_rejected", "POST", "/v1/jobs", b'{"id":"a","payload":{"x":NaN}}', True, 400),
            ("oversized_body", "POST", "/v1/jobs", b"x" * 72000, True, 413),
            ("pagination_limit", "GET", "/v1/jobs?limit=101", None, True, 400),
            ("unknown_job", "GET", "/v1/jobs/absent", None, True, 404),
        ]:
            status, body = raw(server, method, path, body, auth)
            assert status == expected, (name, status, body)
            checks.append(name)
        payload = {"task": "profile_records", "records": [{"age": 3, "name": "A"}, {"age": None}, {"age": "bad"}]}
        assert server.client.submit("profile", payload)["inserted"]
        done = server.client.wait("profile")
        assert done["status"] == "done" and done["result"] == execute_job(payload)
        assert done["result"]["columns"]["name"]["missing"] == 2
        assert not server.client.submit("profile", payload)["inserted"]
        try:
            server.client.submit("profile", {"different": True})
            raise AssertionError("conflicting submission accepted")
        except APIError as exc:
            assert exc.status == 409
        checks.extend(["real_profile_result", "duplicate_id", "idempotency_conflict"])
        server.client.submit("poison", {"task": "unsupported"})
        dead = server.client.wait("poison")
        assert dead["status"] == "dead" and dead["attempts"] == 3
        server.client.retry("poison")
        retried = server.client.wait("poison")
        assert retried["status"] == "dead" and retried["generation"] > dead["generation"]
        checks.append("dead_letter_retry")
        status, metrics = raw(server, "GET", "/metrics")
        assert status == 200 and b"leasequeue_completed_total" in metrics
        checks.append("metrics")
        # Deterministically retain accepted in-flight/ready work, then kill every process.
        for pid in server.metadata["worker_pids"]:
            os.kill(pid, signal.SIGSTOP)
        ids = [f"recover-{i}" for i in range(12)]
        for job_id in ids:
            server.client.submit(job_id, {"record": job_id})
        stats = server.client.stats()
        assert stats["ready"] + stats["leased"] == len(ids), stats
        server.stop(kill=True)
        server.start()
        assert server.client.get("profile")["result"] == done["result"]
        for job_id in ids:
            assert server.client.wait(job_id)["status"] == "done"
        checks.append("http_acknowledged_jobs_survive_group_sigkill")
        pages = server.client.list(limit=3)
        assert len(pages["jobs"]) == 3
        next_page = server.client.list(limit=3, after_seq=pages["next_after_seq"])
        assert set(j["job_id"] for j in pages["jobs"]).isdisjoint(j["job_id"] for j in next_page["jobs"])
        checks.append("pagination")
    with Server(Path(directory) / "capacity", total=1) as server:
        server.client.submit("one", {})
        server.client.wait("one")
        try:
            server.client.submit("two", {})
            raise AssertionError("retained capacity was ignored")
        except APIError as exc:
            assert exc.status == 429
        checks.append("retained_capacity_429")
    return {"passed": len(checks), "checks": checks, "recovered_acknowledged_jobs": len(ids)}


def quantile(values, fraction):
    return sorted(values)[max(0, min(len(values)-1, int(fraction * len(values) + 0.999999) - 1))]


def benchmark(directory, jobs, clients, repeats):
    payload = {"task": "profile_records", "records": [{"id": i, "name": f"person-{i}", "active": i % 2 == 0} for i in range(16)]}
    trials = []
    for repeat in range(repeats):
        for workers in ((1, 4) if repeat % 2 == 0 else (4, 1)):
            with Server(Path(directory) / f"r{repeat}-w{workers}", workers=workers) as server:
                server.client.submit("warmup", payload)
                server.client.wait("warmup")
                def one(index):
                    client = Client(server.url, TOKEN)
                    start = time.perf_counter_ns()
                    client.submit(f"load-{index}", payload)
                    accepted = time.perf_counter_ns()
                    outcome = client.wait(f"load-{index}", poll=0.01)
                    finish = time.perf_counter_ns()
                    assert outcome["status"] == "done" and outcome["result"] == execute_job(payload)
                    return {"enqueue_ms": (accepted-start)/1e6, "completion_observed_ms": (finish-start)/1e6}
                start = time.perf_counter()
                with ThreadPoolExecutor(max_workers=clients) as pool:
                    rows = list(pool.map(one, range(jobs)))
                elapsed = time.perf_counter() - start
                trials.append({"repeat": repeat, "workers": workers, "jobs": jobs, "clients": clients,
                    "elapsed_seconds": elapsed, "completed_jobs_per_second": jobs/elapsed,
                    "enqueue_p50_ms": quantile([r["enqueue_ms"] for r in rows], .5),
                    "enqueue_p99_ms": quantile([r["enqueue_ms"] for r in rows], .99),
                    "completion_observed_p50_ms": quantile([r["completion_observed_ms"] for r in rows], .5),
                    "completion_observed_p99_ms": quantile([r["completion_observed_ms"] for r in rows], .99),
                    "raw_job_timings": rows})
    return {"workload": {"jobs_per_trial": jobs, "clients": clients, "repeats": repeats,
                "payload_json_bytes": len(json.dumps(payload, separators=(",", ":")).encode()),
                "task": "profile_records, 16 records", "arrival_model": "closed-loop fixed clients",
                "completion_poll_interval_ms": 10},
            "scope": "HTTP enqueue through observed persisted completion; polling adds up to its interval plus scheduling delay; sample p99 is not a production SLO",
            "raw_trials": trials,
            "median_completed_jobs_per_second": {str(w): statistics.median(t["completed_jobs_per_second"] for t in trials if t["workers"] == w) for w in (1, 4)}}


def main():
    if not __debug__:
        raise SystemExit("service proof refuses Python -O")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=100)
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not 1 <= args.jobs <= 1000 or not 1 <= args.clients <= 16 or not 1 <= args.repeats <= 5:
        parser.error("jobs 1..1000, clients 1..16, repeats 1..5")
    with tempfile.TemporaryDirectory(prefix="leasequeue-http-proof-") as directory:
        report = {"integration": integration(Path(directory)/"integration"),
                  "benchmark": benchmark(Path(directory)/"load", args.jobs, args.clients, args.repeats),
                  "environment": {"python": sys.version, "os": platform.platform()}, "status": "passed"}
    encoded = json.dumps(report, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded + "\n")
    print(json.dumps({"status": report["status"], "integration": report["integration"],
                      "median_completed_jobs_per_second": report["benchmark"]["median_completed_jobs_per_second"]}, indent=2))


if __name__ == "__main__":
    main()
