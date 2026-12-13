#!/usr/bin/env python3
"""One command: correctness, real process crashes, paired ingestion benchmark, demo."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import signal
import sys
import time


def main() -> None:
    if not __debug__:
        raise SystemExit("Verification refuses Python -O because proof assertions must execute")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--stress-jobs", type=int, default=100000)
    parser.add_argument("--service-jobs", type=int, default=100)
    parser.add_argument("--service-repeats", type=int, default=3)
    parser.add_argument("--offline", action="store_true",
                        help="Exercise the API in process and omit socket tests and the TCP benchmark")
    parser.add_argument("--output", type=Path, default=Path("results/local"))
    args = parser.parse_args()
    if not 1 <= args.jobs <= 65536 or not 1 <= args.repeats <= 20 or not 1 <= args.stress_jobs <= 100000:
        parser.error("benchmark jobs must be 1..65536, repeats 1..20, stress-jobs 1..100000")
    if not 1 <= args.service_jobs <= 1000 or not 1 <= args.service_repeats <= 5:
        parser.error("service-jobs must be 1..1000 and service-repeats 1..5")
    root = Path(__file__).resolve().parent
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    # Fault injection is scoped to dedicated children, never inherited by tests/demo.
    environment = dict(os.environ)
    environment.pop("LEASEQUEUE_FAULT", None)
    environment["PYTHONHASHSEED"] = "0"
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    if args.offline:
        environment["LEASEQUEUE_OFFLINE_TESTS"] = "1"
    else:
        environment.pop("LEASEQUEUE_OFFLINE_TESTS", None)
    steps = [
        ("tests", ["-m", "unittest", "discover", "-s", "tests", "-v"]),
        ("faults", ["-m", "proof.faults", "--output", str(output / "faults.json")]),
        ("benchmark", ["-m", "proof.queue", "--jobs", str(args.jobs), "--repeats", str(args.repeats),
                       "--seed", "42", "--payload-bytes", "1024", "--output", str(output / "benchmark.json")]),
        ("demo", ["-m", "leasequeue", "demo", "--jobs", "100", "--workers", "2"]),
        ("stress", ["-m", "proof.stress", "--jobs", str(args.stress_jobs), "--output", str(output / "stress.json")]),
    ]
    if not args.offline:
        steps.append(("drain", ["-m", "proof.drain", "--output", str(output / "drain.json")]))
        steps.append(("service", ["-m", "proof.service", "--jobs", str(args.service_jobs),
                     "--repeats", str(args.service_repeats), "--output", str(output / "service.json")]))
    report = {"status": "running", "steps": [], "mode": "in-process ASGI" if args.offline else "ASGI and TCP",
              "limits": [
        "The ingestion benchmark measures commit batching. HTTP trials are separate.",
        "SIGKILL proves tested process-crash behavior, not power-loss durability.",
        "Docker/CI execution is separate from this native verification."
    ]}
    if args.offline:
        report["limits"].append("TCP service load and two-server redirect test omitted in offline mode.")
    (output / "verification.json").write_text(json.dumps(report, indent=2) + "\n")
    for name, command in steps:
        print(f"[{name}] running", flush=True)
        started = time.perf_counter()
        try:
            child = subprocess.Popen([sys.executable, *command], cwd=root, env=environment,
                                     text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                     start_new_session=True)
            stdout, stderr = child.communicate(timeout=600)
            log = stdout + stderr
            (output / f"{name}.log").write_text(log, encoding="utf-8")
            status = {"name": name, "returncode": child.returncode,
                      "seconds": time.perf_counter() - started}
        except subprocess.TimeoutExpired as exc:
            os.killpg(child.pid, signal.SIGKILL)
            child.communicate()
            status = {"name": name, "returncode": 124, "seconds": time.perf_counter() - started}
            log = f"Subprocess exceeded 600-second deadline: {exc}\n"
            (output / f"{name}.log").write_text(log, encoding="utf-8")
        report["steps"].append(status)
        if status["returncode"]:
            report["status"] = "failed"
            (output / "verification.json").write_text(json.dumps(report, indent=2) + "\n")
            print(log, file=sys.stderr)
            raise SystemExit(status["returncode"])
        print(f"[{name}] passed ({status['seconds']:.2f}s)", flush=True)
    report["status"] = "passed"
    report["source_sha256"] = {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted([root / "verify.py"] + [
            source for folder in ("leasequeue", "proof", "examples", "tests")
            for source in (root / folder).rglob("*.py")])
    }
    (output / "verification.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Proof artifacts: {output}")


if __name__ == "__main__":
    main()
