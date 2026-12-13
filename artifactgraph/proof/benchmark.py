"""Paired uncached/cold-cache trials, warm reuse, and one-input invalidation."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import resource
import statistics
import sys
import tempfile

from artifactgraph import run_pipeline
from artifactgraph.engine import ENGINE_SHA256, VERSION


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def fixture(root, rows, seed):
    source = root / "source"
    source.mkdir()
    rng = random.Random(seed)
    expected, tasks, hashes = [], [], {}
    for partition in range(4):
        records = [{"value": rng.randrange(1_000_000), "partition": partition,
                    "id": index, "label": "record-" + str(index)} for index in range(rows)]
        expected.extend(records)
        name = f"part-{partition}.jsonl"
        path = source / name
        path.write_text("".join(json.dumps(row) + "\n" for row in records))
        hashes[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        tasks.append({"id": f"p{partition}", "inputs": [name], "operation": "normalize_jsonl",
                      "output": f"clean/{name}"})
    tasks += [
        {"id": "merge", "deps": [f"p{i}" for i in range(4)], "operation": "merge_jsonl", "output": "merged.jsonl"},
        {"id": "digest", "deps": ["merge"], "operation": "sha256", "output": "digest.json"},
        {"id": "report", "deps": ["merge", "digest"], "operation": "report", "output": "report.json"},
    ]
    manifest = root / "pipeline.json"
    manifest.write_text(json.dumps({"tasks": tasks}))
    return source, manifest, expected, hashes


def verify_outputs(report, output, expected):
    observed = [json.loads(line) for line in (output / "merged.jsonl").read_text().splitlines()]
    require(observed == expected, "merged output differs from generated records oracle")
    return {row["id"]: row["sha256"] for row in report["results"]}


def benchmark(rows=1000, repeats=5, workers=2, seed=42):
    for name, value, maximum in (("rows", rows, 10000), ("repeats", repeats, 20), ("workers", workers, 16)):
        if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= maximum:
            raise ValueError(f"{name} must be 1..{maximum}")
    raw, input_hashes = [], None
    for repetition in range(repeats):
        with tempfile.TemporaryDirectory(prefix="artifactgraph-benchmark-") as directory:
            root = Path(directory)
            source, manifest, expected, input_hashes = fixture(root, rows, seed)
            cache = root / "cache"
            reports, digests = {}, {}
            order = ["uncached", "cold_cache"] if repetition % 2 == 0 else ["cold_cache", "uncached"]
            for position, mode in enumerate(order):
                output = root / mode
                reports[mode] = run_pipeline(manifest, workspace=source, output=output,
                    cache=cache, workers=workers, no_cache=mode == "uncached")
                digests[mode] = verify_outputs(reports[mode], output, expected)
                raw.append({"repetition": repetition, "mode": mode, "position_in_initial_pair": position,
                            **reports[mode]})
            require(digests["cold_cache"] == digests["uncached"], "cold and uncached outputs differ")
            output = root / "warm"
            warm = run_pipeline(manifest, workspace=source, output=output, cache=cache, workers=workers)
            require(warm["executed"] == 0, "warm run unexpectedly executed actions")
            require(verify_outputs(warm, output, expected) == digests["uncached"], "warm output differs")
            raw.append({"repetition": repetition, "mode": "warm_cache", **warm})
            mutation = {"value": -1, "partition": 0, "id": rows, "label": "changed"}
            with (source / "part-0.jsonl").open("a") as stream:
                stream.write(json.dumps(mutation) + "\n")
            changed_expected = expected[:rows] + [mutation] + expected[rows:]
            output = root / "changed"
            changed = run_pipeline(manifest, workspace=source, output=output, cache=cache, workers=workers)
            changed_digests = verify_outputs(changed, output, changed_expected)
            require({row["id"] for row in changed["results"] if not row["cache_hit"]} ==
                    {"p0", "merge", "digest", "report"}, "changed input did not rebuild exact descendants")
            raw.append({"repetition": repetition, "mode": "changed_input", **changed})
            output = root / "changed_uncached"
            changed_baseline = run_pipeline(manifest, workspace=source, output=output, cache=cache,
                                            workers=workers, no_cache=True)
            require(verify_outputs(changed_baseline, output, changed_expected) == changed_digests,
                    "changed cached and uncached outputs differ")
            raw.append({"repetition": repetition, "mode": "changed_uncached", **changed_baseline})
    modes = ("uncached", "cold_cache", "warm_cache", "changed_input", "changed_uncached")
    summary = {}
    for mode in modes:
        selected = [row for row in raw if row["mode"] == mode]
        times = [row["elapsed_seconds"] for row in selected]
        summary[mode] = {"median_seconds": statistics.median(times), "min_seconds": min(times),
                         "max_seconds": max(times), "executed_actions": [row["executed"] for row in selected],
                         "cache_hits": [row["cache_hits"] for row in selected]}
    paired = []
    for repetition in range(repeats):
        pair = {row["mode"]: row for row in raw if row["repetition"] == repetition}
        paired.append(pair["uncached"]["elapsed_seconds"] / pair["warm_cache"]["elapsed_seconds"])
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {"status": "passed", "workload": {"rows_per_partition": rows, "partitions": 4,
            "tasks": 7, "repeats": repeats, "workers": workers, "seed": seed,
            "input_sha256": input_hashes}, "environment": {"python": sys.version,
            "os": platform.platform(), "logical_cpus": os.cpu_count(), "engine_sha256": ENGINE_SHA256,
            "operation_version": VERSION, "peak_benchmark_process_rss_bytes": int(rss if sys.platform == "darwin" else rss * 1024),
            "memory_scope": "whole benchmark process, including fixtures and all retained reports",
            "cache_scope": "application cache only; OS filesystem caches were not flushed"},
            "summary": summary, "paired_uncached_over_warm_ratios": paired,
            "paired_uncached_over_warm_ratio_median": statistics.median(paired), "raw_trials": raw}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    try:
        report = benchmark(args.rows, args.repeats, args.workers, args.seed)
    except ValueError as exc:
        parser.error(str(exc))
    encoded = json.dumps(report, indent=2, sort_keys=True)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded + "\n")
        print(json.dumps({"output": str(args.output), "summary": report["summary"]}, indent=2))
    else:
        print(encoded)


if __name__ == "__main__":
    main()
