"""Recompute report metrics from the raw TCP samples without rerunning the service."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
from pathlib import Path
import statistics


def require(condition, message):
    if not condition:
        raise ValueError(message)


def check_trial(row, jobs, batch, clients):
    samples = row["samples"]
    require(row["jobs"] == row["retained_results_verified"] == jobs, "retained count")
    require(row["final_stats"] == dict(ready=0, leased=0, done=jobs, dead=0, total=jobs), "terminal counts")
    require(row["requests"] == len(samples) == (jobs + batch - 1) // batch, "request count")
    lane_ends = [0] * clients
    for index, (first, count, offset, elapsed) in enumerate(samples):
        require(all(type(n) is int for n in (first, count, offset, elapsed)), "non-integer sample")
        require(first == index * batch and count == min(batch, jobs - first), "batch coverage")
        lane = index % clients
        require(offset >= lane_ends[lane] and elapsed > 0, "overlap in a closed-loop lane")
        lane_ends[lane] = offset + elapsed
    require(min(item[2] for item in samples) == 0, "missing start")
    seconds = max(lane_ends) / 1e9
    require(math.isclose(row["admission_seconds"], seconds), "admission window")
    require(math.isclose(row["acknowledged_jobs_per_second"], jobs / seconds), "jobs/s")
    require(math.isclose(row["acknowledged_requests_per_second"], len(samples) / seconds), "requests/s")
    observed = row["through_observed_completion_seconds"]
    require(math.isfinite(observed) and observed >= seconds, "completion window")
    require(math.isclose(row["completed_jobs_per_second"], jobs / observed), "completions/s")
    ordered = sorted(sample[3] for sample in samples)
    for p in (50, 95, 99):
        # For 1-based nearest-rank percentiles, ceil(n*p/100)-1 == (n*p-1)//100.
        expected = ordered[(len(ordered) * p - 1) // 100] / 1e6
        require(math.isclose(row["ack"][f"p{p}_ms"], expected), f"ack p{p}")


def check(report, check_source=False):
    require(report["status"] == "passed", "benchmark did not pass")
    config = report["workload"]
    batches = config["batches"]
    trials = report["trials"]
    require(batches and config["repeats"] >= 1, "empty workload")
    expected = [(i + 1, size) for i in range(config["repeats"])
                for size in (batches if i % 2 == 0 else reversed(batches))]
    require([(item["repeat"], item["batch"]) for item in trials] == expected, "trial order")
    for row in trials:
        check_trial(row, config["jobs_per_trial"], row["batch"], config["clients"])
    for batch in batches:
        group = [row for row in trials if row["batch"] == batch]
        summary = report["medians"][str(batch)]
        for key in ("acknowledged_jobs_per_second", "completed_jobs_per_second"):
            require(math.isclose(summary[key], statistics.median(row[key] for row in group)), key)
        for key in ("p50_ms", "p95_ms", "p99_ms"):
            require(math.isclose(summary["ack"][key], statistics.median(row["ack"][key] for row in group)), key)
    if check_source:
        root = Path(__file__).resolve().parents[1]
        sources = [*root.glob("leasequeue/*.py"), root / "proof/tcp.py", root / "proof/service.py"]
        expected = {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sources}
        require(expected == report["environment"]["source_sha256"], "source digests differ")
    return {"trials": len(trials), "jobs": sum(t["jobs"] for t in trials),
            "requests": sum(t["requests"] for t in trials)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--check-source", action="store_true")
    args = parser.parse_args()
    print(json.dumps(check(json.loads(args.report.read_bytes()), args.check_source), indent=2))
