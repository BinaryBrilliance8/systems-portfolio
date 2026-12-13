#!/usr/bin/env python3
"""One command: tests, real crash recovery, example artifacts and paired benchmark."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--output", type=Path, default=Path("results/local"))
    args = parser.parse_args()
    if not 1 <= args.rows <= 10000 or not 1 <= args.repeats <= 20:
        parser.error("rows must be 1..10000; repeats must be 1..20")
    root = Path(__file__).resolve().parent
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env.pop("ARTIFACTGRAPH_FAULT", None)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    steps = [
        ("tests", ["-m", "unittest", "discover", "-s", "tests", "-v"]),
        ("example", ["-m", "artifactgraph", "examples/pipeline.json", "--workspace", "examples",
                     "--output", str(output / "example"), "--cache", str(output / "example-cache"),
                     "--report", str(output / "example.json")]),
        ("benchmark", ["-m", "proof.benchmark", "--rows", str(args.rows), "--repeats", str(args.repeats),
                       "--output", str(output / "benchmark.json")]),
    ]
    report = {"status": "running", "steps": []}
    (output / "verification.json").write_text(json.dumps(report, indent=2) + "\n")
    for name, command in steps:
        print(f"[{name}] running", flush=True)
        started = time.perf_counter()
        child = subprocess.Popen([sys.executable, *command], cwd=root, env=env, stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, text=True, start_new_session=True)
        try:
            stdout, stderr = child.communicate(timeout=180)
            code = child.returncode
        except subprocess.TimeoutExpired:
            os.killpg(child.pid, signal.SIGKILL)
            stdout, stderr = child.communicate()
            stderr += "\nVerification step exceeded 180-second deadline\n"
            code = 124
        (output / f"{name}.log").write_text(stdout + stderr)
        report["steps"].append({"name": name, "returncode": code, "seconds": time.perf_counter() - started})
        if code:
            report["status"] = "failed"
            (output / "verification.json").write_text(json.dumps(report, indent=2) + "\n")
            print(stdout + stderr, file=sys.stderr)
            raise SystemExit(code)
        print(f"[{name}] passed", flush=True)
    report["status"] = "passed"
    sources = [root / "verify.py"]
    for directory in ("artifactgraph", "tests", "proof"):
        sources.extend(sorted((root / directory).rglob("*.py")))
    report["source_sha256"] = {str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
                               for path in sources}
    report["limits"] = ["Application-cache measurements do not imply cold filesystem cache.",
                        "SIGKILL tests process crashes, not power loss.", "See the hosting workflow for container and CI status."]
    (output / "verification.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"Proof and generated artifacts: {output}")


if __name__ == "__main__":
    main()
